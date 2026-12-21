#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==2.0.1"]
# ///
"""Cache days of the private Divvy archive and query them with DuckDB SQL.

  divvy.py load                          the 7 most recent archived days
  divvy.py load 2026-12-14 2026-12-20    an inclusive range of Chicago dates
  divvy.py sql "SELECT ..."              all cached days (or pipe SQL on stdin)

Only GET requests are sent. Files are cached in data/divvy-analysis, which git ignores.
"""
import argparse
import hashlib
import json
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

API = "https://api.cloudflare.com/client/v4/accounts"
PREFIX = "timezone=America.Chicago/system=divvy/"
CACHE = Path(__file__).resolve().parents[4] / "data" / "divvy-analysis"

# IDs in a file are only unique within that file, so each day is flattened on its own.
FLATTEN = """
CREATE TEMP TABLE info AS
SELECT r.station_id,
       arg_max(r.record_json->>'name', o.observed_at) AS name,
       arg_max(r.record_json->>'short_name', o.observed_at) AS short_name,
       arg_max(r.capacity, o.observed_at) AS capacity,
       arg_max(r.lat, o.observed_at) AS lat,
       arg_max(r.lon, o.observed_at) AS lon
FROM archive o
JOIN archive m ON m.payload_id = o.payload_id AND m.row_kind = 'members' AND m.collection = 'stations'
JOIN archive r ON r.record_id = m.record_id AND r.row_kind = 'records'
WHERE o.row_kind = 'observations' AND o.feed = 'station_information'
GROUP BY r.station_id;

COPY (SELECT DATE '{day}' AS d, *, coalesce(short_name LIKE 'CHI%', false) AS docked FROM info)
TO '{out}/stations.parquet';

COPY (
  SELECT DATE '{day}' AS d, o.observed_at, o.source_at, r.station_id, i.name, i.capacity,
         coalesce(i.short_name LIKE 'CHI%', false) AS docked,
         r.is_installed AND r.is_renting
           AND o.source_at - r.last_reported <= INTERVAL 1 HOUR AS usable,
         r.num_vehicles_available AS bikes,
         coalesce(TRY_CAST(r.record_json->>'num_ebikes_available' AS INTEGER), 0) AS ebikes,
         coalesce(TRY_CAST(r.record_json->>'num_scooters_available' AS INTEGER), 0) AS scooters,
         r.num_vehicles_disabled AS bikes_disabled,
         r.num_docks_available AS docks, r.num_docks_disabled AS docks_disabled,
         r.is_installed, r.is_renting, r.is_returning, r.last_reported
  FROM archive o
  JOIN archive m ON m.payload_id = o.payload_id AND m.row_kind = 'members' AND m.collection = 'stations'
  JOIN archive r ON r.record_id = m.record_id AND r.row_kind = 'records'
  LEFT JOIN info i ON i.station_id = r.station_id
  WHERE o.row_kind = 'observations' AND o.feed = 'station_status'
) TO '{out}/snapshots.parquet';
"""

COVERAGE = """
WITH polls AS (
  SELECT d, observed_at, epoch(observed_at - lag(observed_at) OVER (ORDER BY observed_at)) AS gap
  FROM (SELECT DISTINCT d, observed_at FROM snapshots)
), stations_seen AS (
  SELECT d, count(DISTINCT station_id) AS stations,
         count(DISTINCT station_id) FILTER (docked) AS docked,
         round(100 * avg(usable::INT) FILTER (docked), 1) AS docked_usable_pct
  FROM snapshots GROUP BY d
)
SELECT d, dayname(d) AS weekday, count(*) AS snapshots,
       strftime(min(observed_at), '%H:%M') AS first, strftime(max(observed_at), '%H:%M') AS last,
       round(max(gap)) AS max_gap_s, any_value(stations) AS stations, any_value(docked) AS docked,
       any_value(docked_usable_pct) AS docked_usable_pct
FROM polls JOIN stations_seen USING (d) GROUP BY d ORDER BY d
"""


def get(path):
    request = urllib.request.Request(API + path)
    # In a Claude cloud session the network proxy adds the saved token to the request.
    if token := os.environ.get("CLOUDFLARE_API_TOKEN"):
        request.add_header("Authorization", f"Bearer {token}")
    for attempt in range(4):
        try:
            return urllib.request.urlopen(request, timeout=120)
        except urllib.error.HTTPError as error:
            if error.code == 429 and attempt < 3:
                wait = min(int(error.headers.get("Retry-After") or 15), 60) + 1
                print(f"Cloudflare rate limit: waiting {wait}s", file=sys.stderr)
                time.sleep(wait)
                continue
            sys.exit(
                f"Cloudflare HTTP {error.code}: {error.read(500).decode(errors='replace')}\n"
                "If this is an authentication error: the archive needs an R2 API token with 'Admin Read only' "
                "permission (bucket-scoped tokens fail on this API).\n"
                "  Claude cloud session: save it as a bearer credential for api.cloudflare.com (request_credential).\n"
                "  Local: set CLOUDFLARE_API_TOKEN."
            )


def find_archive():
    """Return the API path and archived days of the bucket that holds Divvy partitions."""
    account = os.environ.get("CLOUDFLARE_ACCOUNT_ID")
    if not account:
        accounts = json.load(get(""))["result"]
        if len(accounts) != 1:
            sys.exit(f"The token can see {len(accounts)} Cloudflare accounts. Set CLOUDFLARE_ACCOUNT_ID.")
        account = accounts[0]["id"]
    for bucket in json.load(get(f"/{account}/r2/buckets"))["result"]["buckets"]:
        if "gbfs" in bucket["name"]:
            path = f"/{account}/r2/buckets/{bucket['name']}/objects"
            if days := archived_days(path):
                return path, days
    sys.exit("No bucket with 'gbfs' in its name holds Divvy partitions.")


def archived_days(bucket):
    days, query = [], {"prefix": PREFIX, "per_page": 1000}
    while True:
        page = json.load(get(f"{bucket}?{urllib.parse.urlencode(query)}"))
        days += re.findall(r"date=([\d-]+)/manifest\.json", " ".join(o["key"] for o in page["result"]))
        cursor = (page.get("result_info") or {}).get("cursor")
        if not cursor:
            return sorted(days)
        query["cursor"] = cursor


def cache_day(bucket, day):
    base = f"{bucket}/{PREFIX}date={day}/"
    file = json.load(get(base + "manifest.json"))["files"][0]
    final = CACHE / day
    # A republished day has a new hash in its filename, which makes the cached copy stale.
    if (final / file["file"]).exists():
        return
    work = CACHE / f".{day}.partial"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    digest = hashlib.sha256()
    with get(base + file["file"]) as response, open(work / file["file"], "wb") as target:
        while chunk := response.read(1 << 20):
            digest.update(chunk)
            target.write(chunk)
    if digest.hexdigest() != file["sha256"]:
        sys.exit(f"{day}: the download does not match the manifest's SHA-256.")
    with duckdb.connect() as db:
        db.execute(f"CREATE VIEW archive AS FROM read_parquet('{work}/{file['file']}', hive_partitioning=false)")
        db.execute(FLATTEN.format(day=day, out=work))
    shutil.rmtree(final, ignore_errors=True)
    work.rename(final)


def connect():
    days = sorted(p.name for p in CACHE.glob("????-??-??"))
    if not days:
        sys.exit("No days are cached yet. Run the load command first.")
    db = duckdb.connect()
    db.execute("SET TimeZone = 'America/Chicago'")
    db.execute(f"CREATE VIEW snapshots AS FROM read_parquet('{CACHE}/????-??-??/snapshots.parquet')")
    db.execute(f"""CREATE VIEW stations AS
        SELECT station_id, max_by(COLUMNS(* EXCLUDE (d, station_id)), d), min(d) AS first_day, max(d) AS last_day
        FROM read_parquet('{CACHE}/????-??-??/stations.parquet') GROUP BY station_id""")
    db.execute(f"""CREATE VIEW archive AS
        SELECT * EXCLUDE (filename), regexp_extract(filename, '([0-9-]+)/archive-', 1)::DATE AS d
        FROM read_parquet('{CACHE}/????-??-??/archive-*.parquet', hive_partitioning=false, filename=true)""")
    return db, days


def show(db, sql, rows):
    for statement in db.extract_statements(sql):
        if (result := db.sql(statement.query)) is not None:
            result.show(max_rows=rows, max_width=10_000, max_col_width=80)


def load(start, end):
    bucket, available = find_archive()
    wanted = [d for d in available if start <= d <= (end or start)] if start else available[-7:]
    if not wanted:
        sys.exit(f"No archived days in that range. The archive has {available[0]} to {available[-1]}.")
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda day: cache_day(bucket, day), wanted))
    print(f"Archive has {available[0]} to {available[-1]} ({len(available)} days). Cached days:")
    show(connect()[0], COVERAGE, 400)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    loader = commands.add_parser("load")
    loader.add_argument("start", nargs="?")
    loader.add_argument("end", nargs="?")
    query = commands.add_parser("sql")
    query.add_argument("query", nargs="?")
    query.add_argument("--rows", type=int, default=60, help="rows to print per result")
    args = parser.parse_args()
    if args.command == "load":
        load(args.start, args.end)
    else:
        db, days = connect()
        print(f"{len(days)} cached days: {days[0]} to {days[-1]}", file=sys.stderr)
        show(db, args.query or sys.stdin.read(), args.rows)


if __name__ == "__main__":
    main()
