# Parquet archive format v1

Each manifest describes the successful observations of one system on one **local collection date** in the configured IANA timezone. Download the single Parquet file named in its `files` array. Each row carries one of four `row_kind` values. Each row group contains a single kind, allowing readers to skip groups belonging to other tables. Columns used only by other kinds are null. The manifest records the file checksum, row counts, `timezone`, and the half-open UTC epoch-millisecond interval `[start_ms, end_ms)`. Legacy manifests without those three fields describe UTC days. Chicago’s daylight-saving transitions produce 23-hour and 25-hour intervals. A new export for an open day can point to a new file.

| Row kind | Grain and keys | Contents |
| --- | --- | --- |
| `observations` | One successful HTTP observation, including 304 responses. Primary key `observation_id`. | System, feed, language, final URL, HTTP status, collection time `observed_at`, source time `source_at`, source TTL in seconds, GBFS version, `envelope_json`, and `payload_id`. |
| `payloads` | One distinct JSON `data` value referenced in the partition. Primary key `payload_id`. | `data_sha256` identifies the canonical data bytes stored by the collector. `data_template_json` contains the data value with its top-level arrays emptied. |
| `members` | One array position in a distinct payload. Key `(payload_id, collection, ordinal)`. | `collection` is the exact JSON property name. It is null for a root array. `ordinal` is zero-based and `record_id` references `records`. |
| `records` | One distinct JSON array element across the entire partition. Primary key `record_id`. | Canonical `record_json` includes all source fields, nested values and provider extensions. Frequently queried station and vehicle fields also have typed columns. |

When switching the partition timezone after pruning, a date can include intervals already removed from SQLite. The manifest's optional `previously_pruned_ranges_ms` lists those intervals as half-open UTC epoch-millisecond pairs. Consult the earlier archive for that part of the date. Filter multi-file queries to the intended timezone so overlapping exports of retained data are counted once.

All IDs used in joins should be scoped to the partition and manifest. The same record can appear at several positions, in several collections or across many payloads. A successful observation always has a payload, including when the operator advertises an empty collection. Network failures produce no observation. A gap in observation times is a gap in coverage.

Both timestamps in `observations` use UTC with millisecond precision. The envelope retains the original source values. The string `language` is empty for discovery without a language wrapper. A null typed value indicates a missing or unrecognized source value. Examine `record_json` for the source representation.

## Query a partition in DuckDB

From the directory containing `manifest.json` and its Parquet file, run the following in DuckDB. For an HTTP archive, supply the published Parquet URL to `read_parquet`.

```sql
SET VARIABLE archive_file = (
  SELECT files[1].file FROM read_json_auto('manifest.json')
);
CREATE TEMP VIEW archive AS
  FROM read_parquet(getvariable('archive_file'), hive_partitioning=false);
CREATE TEMP VIEW observations AS FROM archive WHERE row_kind = 'observations';
CREATE TEMP VIEW payloads AS FROM archive WHERE row_kind = 'payloads';
CREATE TEMP VIEW members AS FROM archive WHERE row_kind = 'members';
CREATE TEMP VIEW records AS FROM archive WHERE row_kind = 'records';
```

To count available vehicles across all stations at each successful status observation, join through the payload membership. The left joins include observations with an empty station list. If stations are present but none supply a numeric availability count, the result is null.

```sql
SELECT o.observation_id, o.observed_at, o.source_at,
       count(m.record_id) AS station_rows,
       count(r.num_vehicles_available) AS rows_with_availability,
       CASE WHEN count(m.record_id) = 0 THEN 0
            ELSE sum(r.num_vehicles_available) END AS available_vehicles
FROM observations o
LEFT JOIN members m ON m.payload_id = o.payload_id AND m.collection = 'stations'
LEFT JOIN records r ON r.record_id = m.record_id
WHERE o.feed = 'station_status'
GROUP BY o.observation_id, o.observed_at, o.source_at
ORDER BY o.observed_at, o.observation_id;
```

The numeric `num_vehicles_available` and `num_vehicles_disabled` columns accept the equivalent legacy `num_bikes_*` fields. The string `vehicle_id` accepts `bike_id`. Additional projections include `station_id`, `vehicle_type_id`, `capacity`, `num_docks_available`, `num_docks_disabled`, `lat`, `lon`, `current_range_meters`, and the UTC timestamp `last_reported`. The boolean fields `is_installed`, `is_renting`, `is_returning`, `is_reserved` and `is_disabled` accept booleans and legacy 0/1 integers.

## Reconstruct an observation

1. Look up its `payload_id` and parse that payload's `data_template_json`.
2. For each collection in that payload's `members`, join to `records` and parse `record_json` in ascending `ordinal` order. Append each value to the array with that property name, or to the root array if `collection` is null.
3. Parse the observation's `envelope_json` and set its `data` property to the reconstructed value.

This preserves JSON values, array order and duplicates. Object key order, original whitespace and HTTP transfer encoding are outside the format. Unknown data shapes remain readable from the template and records. For example, nested GeoJSON objects stay in the template when the feed has no top-level array.

## Storage and read costs

Repeated observations reference one payload. Reordering a station list creates membership rows but reuses every unchanged record. A disappearing vehicle simply has no membership in the subsequent payload. Counting distinct records alone will therefore give a different answer from counting stations or vehicles at an observation.

The writer compresses Parquet columns with Zstandard level 6. It encodes ordinal and record IDs as packed integer deltas, dictionary-encodes repeated strings, and bounds row groups and input batches. The export scans one system-day in a SQLite read transaction and builds a temporary record hash index. Plan temporary disk space for that index, the intermediate tables, and the packed file. Resident buffers scale with the largest individual payload and active Parquet writers. The full partition's JSON payloads are read one at a time.

## Divvy replay benchmark

The December 10, 2026 profile supplied 44 live responses. A local HTTP replay served nine rounds of 12 English GBFS documents to the release CLI. Each round used the captured responses for station status, free bikes, station information and alerts. The eight other documents reused their first response. Discovery URLs pointed at the replay server. These choices produced 108 observations and 36 distinct data payloads. [Divvy profile](divvy-profile.md)

| Representation of the same 108 responses | Bytes |
| --- | ---: |
| Original uncompressed replay responses | 18,466,004 |
| Gzip level 6, each response compressed independently | 1,776,562 |
| Zstandard level 6, each response compressed independently | 1,540,823 |
| Single Parquet file, all observations and projected columns | **697,531** |

The Parquet file was **96.2% smaller than raw JSON** and **54.7% smaller than independently Zstandard-compressed JSON**. Its manifest added 572 bytes. There were 51,890 array memberships and 15,621 distinct record values. The small capture window includes repeated static metadata and station lists shuffled by the publisher. Feed mix, cadence and record churn affect the ratio.

With the original writer, three local exports of the populated SQLite database on an ARM64 Mac took 0.75, 0.40 and 0.43 seconds. The highest exporter peak RSS was 65.2 MiB. The timing includes the table scan, content checks, record deduplication, both writing passes, output hash and manifest publication. Replay and database collection occurred before timing.

In a paired release-build comparison on the same 108 observations, smaller writer buffers reduced median peak exporter RSS from 66.02 MiB to 50.12 MiB (24%). Median export time was 0.398 seconds before and 0.390 seconds after. Each build ran one warm-up and three measured local exports. Both produced the same 697,531-byte Parquet file, verified by SHA-256. These figures measure export of this replay, with collection and retention verification outside the timed run.

DuckDB read all 108 observations from the packed file. Replacing each template's arrays from the member and record rows reproduced every replayed JSON document, including array order, checked by parsing and comparing the reconstructed and source documents. The station query above reproduced all nine source totals, from 5,756 available vehicles in the first round to 5,780 in the last.
