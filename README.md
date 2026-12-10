# GBFS Archiver

How many bikes were available at a station yesterday morning? A live bike-share feed gives you the latest count. GBFS Archiver saves those counts over time, so you can answer the question later with SQL.

The archiver reads the [General Bikeshare Feed Specification (GBFS)](https://gbfs.org/), used by bike-share and scooter operators. It starts with Chicago’s Divvy system and accepts other operators’ discovery URLs. The output is **one Parquet file per system per local calendar day**. You can download a day, query it with DuckDB, or run your own collector.

## Try the public archive

The public catalog includes a small synthetic dataset named `example`. It contains six observations of three feeds for two fictional stations. You can use it to try a download or a query without credentials. Chicago Divvy snapshots are held privately while the terms for historical redistribution are clarified. [Data access guide](https://michaelmclean.me/gbfs-archive) · [Machine-readable catalog](https://gbfs-archive.transit-almanac.workers.dev/catalog.json)

To download the example with `curl` and `jq`, run these commands in an empty directory. They read the catalog to find the daily **manifest**, the small JSON file that names the current Parquet file and gives its size and SHA-256 checksum.

```sh
catalog=https://gbfs-archive.transit-almanac.workers.dev/catalog.json
manifest_url=$(curl -fsSL "$catalog" | jq -er 'first(.partitions[] | select(.system == "example") | .manifest_url)')
curl -fsSL "$manifest_url" -o manifest.json
file=$(jq -er '.files[] | select(.table == "archive") | .file' manifest.json)
file_url="${manifest_url%/*}/$file"
curl -fsSL "$file_url" -o "$file"
```

Open DuckDB in that directory and run the query below, or pass the HTTPS `file_url` directly to `read_parquet` to let DuckDB request the bytes it needs. To generate your own sample after installing the CLI, run `python3 examples/make_sample.py sample-archive` with a new or empty output directory. [Sample generator](examples/make_sample.py)

**For scripts and agents**, read `partitions` on each catalog page and follow the absolute `next` URL until it is null. A partition identifies a system, local date, timezone and absolute `manifest_url`. Synthetic systems carry `data_kind: "synthetic"`. Resolve the relative Parquet filename against its manifest URL. Keep the manifest with your download and compare its byte count and SHA-256 against the file. Refresh the manifest before a repeat analysis of an open day since new observations can change the filename.

## What you can learn from the data

| Question | Feed to use |
| --- | --- |
| How many vehicles and docks were available at each station? | `station_status` |
| Where was a station, what was it called, and how large was it? | `station_information` |
| Where did the operator report available free-floating vehicles? | `free_bike_status` in Divvy GBFS 2.3 |
| What vehicle types, prices, service hours or alerts did the operator publish? | `vehicle_types`, `system_pricing_plans`, `system_hours`, `system_alerts` |

Coverage starts when a collector starts polling. In a nine-sample Chicago study, Divvy reported 2,088 stations and updated its station status file about once a minute. Even so, 907 stations in the first snapshot had last reported more than a day earlier. Use `observed_at` for the time the collector saw the file, `source_at` for the operator's file timestamp, and `last_reported` for the station or vehicle's own timestamp. [Divvy feed inventory and freshness measurements](docs/divvy-profile.md)

## Collect your first day

From a checkout of this repository, install the CLI with a current stable Rust toolchain, a C/C++ toolchain and CMake. SQLite is bundled.

```sh
cargo install --path . --locked
gbfs-archiver collect
gbfs-archiver export
```

`collect` fetches one sample of each advertised Divvy feed and saves it in `data/gbfs.sqlite`. `export` makes the samples you already have available immediately, even partway through the day. The default output looks like this.

```text
archive/
  timezone=America.Chicago/
    system=divvy/
      date=YYYY-MM-DD/
        manifest.json
        archive-<sha256>.parquet
```

Each local day has the same manifest and file layout as the public example.

## Read a day in DuckDB

Open DuckDB in the folder containing `manifest.json` and the Parquet file. This query answers “Which feeds did the collector see, how many times, and over what period?”

```sql
SET VARIABLE day_file = (
    SELECT files[1].file FROM read_json_auto('manifest.json')
);

SELECT feed,
       count(*) AS observations,
       min(observed_at) AS first_seen,
       max(observed_at) AS last_seen
FROM read_parquet(getvariable('day_file'), hive_partitioning=false)
WHERE row_kind = 'observations'
GROUP BY feed
ORDER BY feed;
```

In the public example, this query returns two observations each for `gbfs`, `station_information` and `station_status`.

The file keeps four kinds of rows. An **observation** says when the collector saw a feed. A **payload** identifies its contents. **Members** give the records present in each list, in their original order. **Records** contain the source values plus typed columns such as station ID and available vehicles. This lets several observations share the same records, even if an operator rearranges its station list. Scope joins to a single file because IDs can repeat across partitions. The archive format guide includes a working station-availability query and instructions for reconstructing an entire snapshot. [Schema, joins and DuckDB examples](docs/archive-format.md)

## Run a continuous archive

```sh
gbfs-archiver watch
```

The watcher polls each feed when its advertised refresh interval expires, with a 30-second minimum between requests. A failed feed retries independently. A successful HTTP 304 records another observation of the previous contents. Polling state survives a restart.

```mermaid
flowchart LR
    Feed["Live GBFS feeds"] -->|poll| Staging[("SQLite")]
    Staging -->|export one local day| File["Parquet file"]
    File -->|publish filename and checksum| Manifest["Daily manifest"]
    Manifest -->|locate file| Reader["DuckDB or download script"]
```

By default, **at 3 a.m. Chicago time the watcher exports the previous Chicago calendar day**. A Monday batch includes Sunday from midnight to midnight. Daylight saving transitions can give a day 23 or 25 hours. The watcher catches up missed batches when it starts. Collection continues during export.

| Setting | Default | How to change it |
| --- | --- | --- |
| Daily export time | `03:00` local time | `--batch-time` or `GBFS_BATCH_TIME` |
| Calendar timezone | `America/Chicago` | `--batch-timezone` or `GBFS_BATCH_TIMEZONE` |
| Minimum staging retention | `3` days | `--retention-days` or `GBFS_RETENTION_DAYS` |
| SQLite database | `data/gbfs.sqlite` | `--db` or `GBFS_DB` |
| Archive destination | `archive` | `--output` or `GBFS_OUTPUT` |

Both `watch` and `export` keep a completed day in SQLite until its end is at least 72 hours old by default. Before removing it, the archiver checks the destination manifest, streams the stored Parquet file to verify its size and SHA-256, and checks that the day has gained no new observations. If verification fails, it keeps the rows and can rebuild a missing or damaged file. Budget extra staging space for storage outages. New databases return freed pages to disk in small batches.

Use `--retention-days forever` to keep staging, including when exporting a second research copy. Use `--retention-days 0` to clean up verified, completed days immediately. For a one-off export, use `--date YYYY-MM-DD` to choose a local day or `--closed-only` to skip today. `export --force` rebuilds a partition from data still in SQLite.

<details>
<summary>Upgrading an existing archive</summary>

Use `--batch-timezone UTC` to continue writing to an existing UTC archive at its original path. Legacy manifests without timezone metadata describe UTC days. After a timezone change, the first local day can be partial if older observations have already been cleaned up. The manifest lists those intervals so you can find them in the earlier archive.

The original `--prune` flag still requests immediate cleanup of verified, completed days. Older SQLite databases reuse freed space for later writes. To return it to disk, stop the watcher and run `sqlite3 data/gbfs.sqlite 'PRAGMA auto_vacuum=INCREMENTAL; VACUUM;'` once, substituting your database path. Allow temporary disk space for this rebuild. [SQLite vacuum documentation](https://www.sqlite.org/lang_vacuum.html)

</details>

### Collect another operator

Choose a short name and set `DISCOVERY_URL` to the operator's public GBFS discovery URL. SQLite remembers that URL for later runs.

```sh
gbfs-archiver collect --system my-city --url "$DISCOVERY_URL"
gbfs-archiver watch --system my-city --feed station_status,station_information
```

Omit `--feed` to collect every advertised feed. Localized GBFS v1/v2 catalogs default to English, then the first available language. Use `--language` to choose a language. Flat v3 catalogs and operator-specific fields are supported. For unattended use, `GBFS_SYSTEM` and `GBFS_URL` supply the operator settings. The archive includes source URLs, so use public feed URLs.

## Host your own copy

Use a persistent local filesystem for SQLite and leave room for its write-ahead log and temporary export files. For a container on Railway, for example, mount a persistent volume at `/data`, set `GBFS_DB=/data/gbfs.sqlite`, and run one watcher that owns the volume. Back up live SQLite with its backup mechanism or a consistent volume snapshot.

The default build writes to a directory. For cloud storage, install with `cargo install --path . --locked --features cloud`, set `GBFS_OUTPUT`, and provide credentials through your host's secret settings.

| Store | Example destination | What to configure |
| --- | --- | --- |
| Amazon S3 or S3-compatible storage | `s3://my-bucket/gbfs` | AWS credentials and region. Set `AWS_ENDPOINT_URL_S3` for a custom endpoint. |
| Cloudflare R2 | `s3://my-bucket/gbfs` | Bucket-scoped S3 credentials, `AWS_REGION=auto`, and your R2 S3 endpoint in `AWS_ENDPOINT_URL_S3`. |
| Google Cloud Storage | `gs://my-bucket/gbfs` | Google credentials, e.g. `GOOGLE_APPLICATION_CREDENTIALS`. |
| Azure Blob Storage | `az://my-container/gbfs` | Azure account credentials, e.g. `AZURE_STORAGE_ACCOUNT_NAME` and `AZURE_STORAGE_ACCOUNT_KEY`. |

The archiver publishes the Parquet file first and the manifest last. A reader who opens the manifest gets a complete file. Cloud Parquet files use immutable cache headers. Manifests request revalidation. The optional Cloudflare Worker serves the catalog and caches immutable file and range downloads at the edge. Bind your R2 bucket as `ARCHIVE`, set `ARCHIVE_PREFIX` if your destination includes a prefix, and list the system names to publish in `PUBLIC_SYSTEMS`. An empty list exposes an empty catalog. Set `SYNTHETIC_SYSTEMS` to label your generated examples. The hosted reader uses its own public-data bucket. [Example Worker configuration](deploy/cloudflare/cloudflare.config.ts) · [R2 S3 compatibility](https://developers.cloudflare.com/r2/api/s3/api/) · [Cloudflare cache setup](https://developers.cloudflare.com/cache/interaction-cloudflare-products/r2/)

To deploy the reader to your Cloudflare account, edit the Worker name, bucket name and system bindings in the example configuration. Sign in to the Cloudflare CLI, then run these commands from the repository root.

```sh
cd deploy/cloudflare
npm ci
npx cf deploy
```

## Size and verification

A replay of 108 Divvy observations produced a **697,531-byte Parquet file** from 18,466,004 bytes of JSON. It was 54.7% smaller than compressing each response separately with Zstandard. DuckDB reproduced all 108 source documents. Median peak memory for the exporter was 50.1 MiB in three release-build runs. Feed size and the number of records that change between polls affect these numbers. [Benchmark and methodology](docs/archive-format.md#divvy-replay-benchmark)

```sh
cargo fmt --all --check
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo test --locked --all-features
node --test deploy/cloudflare/worker.test.mjs
```

## Software and data licenses

The MIT License covers the archiver and the fictional records created by the sample generator. Each operator sets the terms for its own feed. Divvy’s GBFS 2.3 response omits licensing information, and its published data agreement restricts standalone redistribution. The Chicago profile documents the source links and the licensing issue reported by MobilityData. [MIT License](LICENSE) · [Divvy licensing sources](docs/divvy-profile.md#public-redistribution)
