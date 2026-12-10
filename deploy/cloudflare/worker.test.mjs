import assert from "node:assert/strict";
import test from "node:test";
import worker from "./worker.mjs";

const day = "timezone=America.Chicago/system=example/date=2026-12-10";
const file = day + "/archive-" + "a".repeat(64) + ".parquet";
const base = "https://archive.test/";
const updated = new Date("2026-12-10T12:00:00Z");

function fixture(files, { maxPage = 128, PUBLIC_SYSTEMS = "example", SYNTHETIC_SYSTEMS = "", ARCHIVE_PREFIX = "gbfs" } = {}) {
  const root = ARCHIVE_PREFIX ? ARCHIVE_PREFIX + "/" : "";
  const contents = new Map(Object.entries(files).map(([key, data]) => [root + key, new TextEncoder().encode(data)]));
  const reads = [];
  const metadata = key => contents.has(key) && {
    size: contents.get(key).length, etag: "etag", httpEtag: '"etag"', uploaded: updated,
  };
  const ARCHIVE = {
    async list({ prefix, delimiter, limit = 1000, cursor }) {
      reads.push(["list", prefix]);
      const keys = [...contents.keys()].filter(key => key.startsWith(prefix)).sort();
      const names = delimiter
        ? [...new Set(keys.map(key => key.slice(0, key.indexOf(delimiter, prefix.length) + 1)))]
        : keys;
      const start = Number(cursor || 0);
      const result = names.slice(start, start + Math.min(limit, maxPage));
      const stop = start + result.length;
      return {
        delimitedPrefixes: delimiter ? result : [], objects: delimiter ? [] : result.map(key => ({ key })),
        truncated: stop < names.length, cursor: String(stop),
      };
    },
    async head(key) {
      reads.push(["head", key]);
      return metadata(key) || null;
    },
    async get(key, options) {
      reads.push(["get", key]);
      const meta = metadata(key);
      if (!meta) return null;
      let bytes = contents.get(key);
      if (options?.range) {
        const { offset, length } = options.range;
        bytes = bytes.subarray(offset, offset + length);
        assert.equal(options.onlyIf.etagMatches, meta.etag);
      }
      return { ...meta, body: new Response(bytes).body };
    },
  };
  const env = { ARCHIVE, PUBLIC_SYSTEMS, SYNTHETIC_SYSTEMS, ARCHIVE_PREFIX };
  const writes = [];
  const fetch = (path, init) => worker.fetch(new Request(new URL(path, base), init), env, { waitUntil: p => writes.push(p) });
  return { fetch, reads, writes };
}

test("catalog pages list committed manifests only, including UTC and multi-part IANA timezones", async () => {
  const f = fixture({
    [file]: "123", [day + "/manifest.json"]: "{}",
    "system=example/date=2026-12-08/manifest.json": "{}",
    "timezone=America.Indiana.Indianapolis/system=example/date=2026-03-08/manifest.json": "{}",
    "timezone=America.Chicago/system=private/date=2026-12-08/manifest.json": "{}",
    "timezone=America.Chicago/system=example/date=2026-12-09/partial.tmp": "123",
  }, { maxPage: 1, SYNTHETIC_SYSTEMS: "example,private" });
  const records = [];
  let next = base + "catalog.json";
  const visited = new Set();
  while (next) {
    assert.ok(!visited.has(next), "pagination must advance");
    visited.add(next);
    const response = await f.fetch(next);
    assert.equal(response.headers.get("access-control-allow-origin"), "*");
    const page = await response.json();
    assert.equal(page.version, 1);
    records.push(...page.partitions);
    next = page.next;
  }
  assert.deepEqual(records.map(r => [r.system, r.date, r.timezone]), [
    ["example", "2026-12-08", "UTC"], ["example", "2026-12-10", "America/Chicago"],
    ["example", "2026-03-08", "America/Indiana/Indianapolis"],
  ]);
  assert.equal(records[1].manifest_url, base + day + "/manifest.json");
  assert.ok(records.every(record => record.data_kind === "synthetic"));
  assert.ok(f.reads.every(([, key]) => !key.includes("system=private")));
});

test("private systems, arbitrary keys, and disabled catalogs never fetch a file or consult edge cache", async () => {
  const f = fixture({}, { PUBLIC_SYSTEMS: "" });
  const denied = await f.fetch(file);
  assert.equal(denied.status, 404);
  assert.deepEqual(await (await f.fetch("catalog.json")).json(), { version: 1, partitions: [], next: null });
  assert.deepEqual(f.reads, []);
  const allowed = fixture({});
  for (const path of [file.replace("example", "private"), file + ".bak", "internal/key", day + "/archive-short.parquet"]) {
    for (const method of ["GET", "HEAD"]) assert.equal((await allowed.fetch(path, { method })).status, 404);
  }
  assert.deepEqual(allowed.reads, []);
});

test("HEAD, validators, missing files and preflight", async () => {
  const f = fixture({ [file]: "0123456789", [day + "/manifest.json"]: "{}" });
  const head = await f.fetch(file, { method: "HEAD" });
  assert.equal(head.status, 200);
  assert.equal(head.headers.get("content-length"), "10");
  assert.match(head.headers.get("cache-control"), /immutable/);
  assert.equal(await head.text(), "");
  assert.deepEqual(f.reads.map(([type]) => type), ["head"]);
  const unchanged = await f.fetch(file, { headers: { "If-None-Match": 'W/"etag"' } });
  assert.equal(unchanged.status, 304);
  const manifest = await f.fetch(day + "/manifest.json");
  assert.equal(await manifest.text(), "{}");
  assert.equal(manifest.headers.get("cache-control"), "no-cache");
  assert.equal((await f.fetch(file.replace("12-10", "12-11"))).status, 404);
  assert.equal((await f.fetch(file, { method: "POST" })).status, 405);
  const options = await f.fetch(file, { method: "OPTIONS" });
  assert.equal(options.status, 204);
  assert.match(options.headers.get("access-control-allow-headers"), /Range/);
});

test("range reads include offsets, suffixes, open ends, oversize ends and 416 lengths", async () => {
  const f = fixture({ [file]: "0123456789" });
  for (const [range, result, expected] of [
    ["1-3", "123", "1-3"], ["7-", "789", "7-9"], ["-2", "89", "8-9"], ["8-100", "89", "8-9"],
  ]) {
    const response = await f.fetch(file, { headers: { Range: "bytes=" + range } });
    assert.equal(response.status, 206);
    assert.equal(await response.text(), result);
    assert.equal(response.headers.get("content-range"), "bytes " + expected + "/10");
    assert.equal(response.headers.get("content-length"), String(result.length));
  }
  for (const value of ["bytes=10-", "bytes=9-1", "bytes=-0", "bytes=0-1,3-4", "invalid"]) {
    const response = await f.fetch(file, { headers: { Range: value } });
    assert.equal(response.status, 416, value);
    assert.equal(response.headers.get("content-range"), "bytes */10");
  }
  const changed = await f.fetch(file, { headers: { Range: "bytes=1-3", "If-Range": '"old"' } });
  assert.equal(changed.status, 200);
  assert.equal(await changed.text(), "0123456789");
});

test("cold ranges stream only the requested bytes and cache independently of whole files and CORS", async t => {
  const entries = new Map();
  const reads = [];
  const previous = Object.getOwnPropertyDescriptor(globalThis, "caches");
  Object.defineProperty(globalThis, "caches", { configurable: true, value: { default: {
    async match(request) {
      const key = typeof request === "string" ? request : request.url;
      reads.push(key);
      return entries.get(key)?.clone();
    },
    async put(key, response) {
      assert.equal(response.status, 200);
      entries.set(key, response);
    },
  } } });
  t.after(() => {
    if (previous) Object.defineProperty(globalThis, "caches", previous);
    else delete globalThis.caches;
  });
  const f = fixture({ [file]: "0123456789" });
  const init = { headers: { Range: "bytes=2-4" } };
  assert.equal(await (await f.fetch(file, init)).text(), "234");
  await Promise.all(f.writes);
  const count = f.reads.length;
  const hit = await f.fetch(file, init);
  assert.equal(hit.status, 206);
  assert.equal(hit.headers.get("access-control-allow-origin"), "*");
  assert.equal(hit.headers.get("content-range"), "bytes 2-4/10");
  assert.equal(await hit.text(), "234");
  assert.equal(f.reads.length, count);
  assert.equal(await (await f.fetch(file)).text(), "0123456789");
  await Promise.all(f.writes);
  assert.equal(await (await f.fetch(file + "?untrusted=1")).text(), "0123456789");
  const lookups = reads.length;
  assert.equal((await f.fetch(file.replace("example", "private"))).status, 404);
  assert.equal(reads.length, lookups);
});
