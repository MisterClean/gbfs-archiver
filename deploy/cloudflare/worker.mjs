// The Rust publisher writes these paths relative to the archive destination.
const partitionFile = /^(?:timezone=([\w+-]+(?:\.[\w+-]+)*)\/)?system=([A-Za-z0-9_.-]{1,128})\/date=(\d{4}-\d{2}-\d{2})\/(manifest\.json|archive-[a-f0-9]{64}\.parquet)$/;
const zoneDirectory = /^timezone=[\w+-]+(?:\.[\w+-]+)*\/$/;
const cors = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
  "Access-Control-Allow-Headers": "Range, If-Range, If-None-Match",
  "Access-Control-Expose-Headers": "Accept-Ranges, Content-Length, Content-Range, ETag, Last-Modified",
};

function empty(status, headers = {}) {
  return new Response(null, { status, headers: { ...cors, "Cache-Control": "no-store", ...headers } });
}

// Discover the timezone directories without listing the files of private systems.
// A public cursor is scoped to exactly one allowed system and timezone.
async function catalog(request, bucket, prefix, systems, synthetic) {
  const url = new URL(request.url);
  const scopes = [];
  if (systems.size) {
    const zones = [""];
    let cursor;
    do {
      const page = await bucket.list({ prefix: prefix + "timezone=", delimiter: "/", cursor });
      for (const key of page.delimitedPrefixes) {
        const zone = key.slice(prefix.length);
        if (zoneDirectory.test(zone)) zones.push(zone);
      }
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
    for (const zone of zones) {
      for (const system of systems) scopes.push(zone + "system=" + system + "/");
    }
  }
  scopes.sort();
  const start = url.searchParams.get("scope");
  const partitions = [];
  let next = null;
  let cursor = url.searchParams.get("cursor") || undefined;
  let scans = 0;
  for (const scope of scopes) {
    if (start && scope < start) continue;
    if (scope !== start) cursor = undefined;
    if (++scans > 8 || partitions.length === 128) {
      next = catalogPage(url.origin, scope);
      break;
    }
    const page = await bucket.list({ prefix: prefix + scope, cursor, limit: 128 - partitions.length });
    for (const { key } of page.objects) {
      const path = key.slice(prefix.length);
      const match = partitionFile.exec(path);
      if (!match || match[4] !== "manifest.json" || !systems.has(match[2])) continue;
      partitions.push({
        system: match[2], date: match[3], timezone: match[1]?.replaceAll(".", "/") ?? "UTC",
        manifest_url: new URL("/" + path, url).href,
        ...(synthetic.has(match[2]) ? { data_kind: "synthetic" } : {}),
      });
    }
    if (page.truncated) {
      next = catalogPage(url.origin, scope, page.cursor);
      break;
    }
  }
  const headers = { ...cors, "Content-Type": "application/json", "Cache-Control": "public, max-age=60" };
  return new Response(request.method === "HEAD" ? null : JSON.stringify({ version: 1, partitions, next }), { headers });
}

function catalogPage(origin, scope, cursor) {
  const next = new URL("/catalog.json", origin);
  next.searchParams.set("scope", scope);
  if (cursor) next.searchParams.set("cursor", cursor);
  return next.href;
}

function byteRange(header, size) {
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header);
  if (!match || (!match[1] && !match[2]) || !size) return null;
  const offset = match[1] ? Number(match[1]) : Math.max(0, size - Number(match[2]));
  const end = match[1] && match[2] ? Math.min(size - 1, Number(match[2])) : size - 1;
  if (offset > end || offset >= size) return null;
  return { offset, length: end - offset + 1 };
}

async function fileResponse(request, bucket, key, immutable, ctx) {
  // For a warm whole-file entry Cloudflare's Cache API serves single byte ranges directly.
  // Conditional requests go to R2 so matching validators and changing manifests stay coherent.
  const cache = immutable ? globalThis.caches?.default : undefined;
  const cacheKey = new URL(request.url);
  cacheKey.search = "";
  const range = request.method === "GET" ? request.headers.get("Range") : null;
  const ifRange = request.headers.get("If-Range");
  const ifNoneMatch = request.headers.get("If-None-Match");
  const partKey = new URL(cacheKey);
  if (range) partKey.searchParams.set("bytes", range);

  if (cache && !ifRange && !ifNoneMatch && (!range || /^bytes=(?:\d+-\d*|-\d+)$/i.test(range))) {
    const hit = await cache.match(new Request(cacheKey, { headers: range ? { Range: range } : {} }));
    if (hit?.status === 416) return empty(416, { "Content-Range": hit.headers.get("Content-Range") });
    if (hit && (!range || hit.status === 206)) return request.method === "HEAD" ? new Response(null, hit) : hit;
    if (range) {
      const part = await cache.match(partKey.href);
      if (part) return new Response(part.body, { status: 206, headers: part.headers });
    }
  }

  // HEAD obtains the length for suffix ranges and 416 responses without reading file bytes.
  // Hash-named files never change. For mutable files, R2 checks the version before a ranged read.
  let metadata;
  let slice;
  if (range || request.method === "HEAD" || ifNoneMatch) {
    metadata = await bucket.head(key);
    if (!metadata) return empty(404);
    if (ifNoneMatch?.split(",").some(tag => tag.trim() === "*" || tag.trim().replace(/^W\//, "") === metadata.httpEtag)) {
      return empty(304, { ETag: metadata.httpEtag, "Cache-Control": immutable ? "public, max-age=31536000, immutable" : "no-cache" });
    }
    if (range && (!ifRange || ifRange === metadata.httpEtag || ifRange === metadata.uploaded.toUTCString())) {
      slice = byteRange(range, metadata.size);
      if (!slice) return empty(416, { "Content-Range": "bytes */" + metadata.size });
    }
  }
  let object = metadata;
  if (request.method === "GET") {
    object = await bucket.get(key, slice ? { range: slice, onlyIf: { etagMatches: metadata.etag } } : undefined);
    if (!object) return empty(404);
    if (!object.body) {
      // A mutable manifest was replaced between HEAD and GET. Send its new full representation.
      object = await bucket.get(key);
      if (!object) return empty(404);
      slice = null;
    }
  }

  const headers = new Headers({
    ...cors,
    "Accept-Ranges": "bytes",
    "Content-Type": immutable ? "application/vnd.apache.parquet" : "application/json",
    "Content-Length": String(slice?.length ?? object.size),
    "Cache-Control": immutable ? "public, max-age=31536000, immutable" : "no-cache",
    "ETag": object.httpEtag,
    "Last-Modified": object.uploaded.toUTCString(),
  });
  if (slice) headers.set("Content-Range", `bytes ${slice.offset}-${slice.offset + slice.length - 1}/${object.size}`);
  const response = new Response(request.method === "HEAD" ? null : object.body, { status: slice ? 206 : 200, headers });

  if (cache && request.method === "GET") {
    // Cache API accepts status 200 only for file bodies. Use a separate key for each cold range.
    const copy = response.clone();
    const cached = slice ? new Response(copy.body, { headers: copy.headers }) : copy;
    ctx.waitUntil(cache.put(slice ? partKey.href : cacheKey.href, cached).catch(error => console.warn("Archive cache write failed", error)));
  }
  return response;
}

function systemNames(setting) {
  return new Set((setting ?? "").split(",").map(name => name.trim()).filter(name => /^[A-Za-z0-9_.-]{1,128}$/.test(name)));
}

export default {
  async fetch(request, env, ctx) {
    if (request.method === "OPTIONS") return empty(204);
    if (!["GET", "HEAD"].includes(request.method)) return empty(405, { Allow: cors["Access-Control-Allow-Methods"] });
    const systems = systemNames(env.PUBLIC_SYSTEMS);
    const root = (env.ARCHIVE_PREFIX ?? "").replace(/^\/+|\/+$/g, "");
    const prefix = root ? root + "/" : "";
    const path = new URL(request.url).pathname.slice(1);
    if (path === "catalog.json") return catalog(request, env.ARCHIVE, prefix, systems, systemNames(env.SYNTHETIC_SYSTEMS));
    const match = partitionFile.exec(path);
    if (!match || !systems.has(match[2])) return empty(404);
    return fileResponse(request, env.ARCHIVE, prefix + path, match[4] !== "manifest.json", ctx);
  },
};
