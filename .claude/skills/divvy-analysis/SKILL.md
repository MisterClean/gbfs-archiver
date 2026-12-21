---
name: divvy-analysis
description: Answer questions about Chicago Divvy bikes, e-bikes, scooters, docks or stations from the production archive of minute-by-minute snapshots. Use for any question about trends, availability, empty or full stations, commute patterns, rebalancing, stale stations or feed coverage, and whenever the user asks for prod, archived or historical bike-share data, even if they don't mention the archive or DuckDB.
---

# Divvy analysis

The goal is a correct answer from real production data in a few minutes. The loader handles access, checksums, flattening and the coverage report, so go straight to SQL.

```sh
S=.claude/skills/divvy-analysis/scripts/divvy.py
uv run $S load                          # latest 7 archived days, about 30 s; cached days take 3 s
uv run $S load 2026-12-14 2026-12-20    # or a range of Chicago dates, about 80 MB a day
uv run $S sql "SELECT ...; SELECT ..."  # 1-4 s; also reads SQL from stdin
```

`sql` covers every cached day, so filter on `d` when the question is narrower. It is read-only over the cache, so independent queries can run in parallel. Yesterday's file appears shortly after 3 a.m. Chicago time; today is never in the archive.

## Views

- `snapshots`: one row per station per poll, about 3 million a day. `d` (Chicago date), `observed_at`, `source_at`, `station_id`, `name`, `capacity`, `docked`, `usable`, `bikes`, `ebikes`, `scooters`, `bikes_disabled`, `docks`, `docks_disabled`, `is_installed`, `is_renting`, `is_returning`, `last_reported`
- `stations`: latest `name`, `short_name`, `capacity`, `lat`, `lon`, `docked`, plus `first_day` and `last_day` within the cached days
- `archive`: the raw rows with `d`, for other feeds such as `free_bike_status`. Read `docs/archive-format.md` first; IDs repeat across files, so include `d` in every join.

The session time zone is America/Chicago, so `hour(observed_at)` is local. Polls are about 61 seconds apart, so a share of rows approximates a share of time.

## What the numbers mean

- **Most station rates need `WHERE docked AND usable`.** About 900 of 2,093 locations are not docked stations, mostly 2-space public racks. They sit empty and never update `last_reported`, which swamps any empty-station rate. `usable` means installed, renting and reported within the hour.
- **`bikes` includes `ebikes` but not `scooters`.** Scooters do occupy docks, so `bikes + docks` can fall short of `capacity`.
- **For movement, difference `bikes + bikes_disabled` between polls.** At some stations a bike flips between available and disabled every few minutes, which looks like hundreds of trips a day if you difference `bikes`. Skip pairs more than 120 seconds apart.
- **Movement is not trips.** It includes staff rebalancing and misses a pickup and return within one poll. Vehicle IDs rotate, so they can't be used to count trips or fleet size.

## Access

The files are in a private R2 bucket, read through Cloudflare's API with a token the environment supplies. If the token is missing, the loader says what to request. The public catalog holds only synthetic data. Don't look for keys in the collector's hosting settings: those can write to production, and analysis only needs to read.

If the archive can't be read, say so rather than answering from the live feed or the synthetic example.

## Reporting

Lead with the finding. Include the dates covered, that times are Chicago time, and any caveat that could change the conclusion, such as a short window or a partial first day (December 10, 2026).
