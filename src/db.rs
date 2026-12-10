//! SQLite holds compressed GBFS data, individual fetches, and durable polling state.

use std::fs;
use std::io::Cursor;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, named_params, params};
use serde_json::Value;
use sha2::{Digest, Sha256};

const APPLICATION_ID: i64 = 0x4742_4653; // GBFS
const SCHEMA_VERSION: i64 = 2;

pub(crate) fn open(path: &Path) -> Result<Connection> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    let mut conn = Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
    conn.busy_timeout(Duration::from_secs(10))?;
    // The exporter's daily record dictionary can exceed the collector's working set.
    conn.execute_batch(
        "PRAGMA foreign_keys = ON; PRAGMA temp_store = FILE; PRAGMA journal_size_limit = 4194304;",
    )?;
    // SQLite can enable incremental page reclamation before the first schema
    // transaction. Existing databases can keep reusing free pages in place.
    let page_count: i64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    if page_count == 0 {
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let app: i64 = tx.query_row("PRAGMA application_id", [], |row| row.get(0))?;
    let version: i64 = tx.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if app == 0 && version == 0 {
        let objects: i64 = tx.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
            [],
            |row| row.get(0),
        )?;
        ensure!(objects == 0, "database already contains unrelated tables");
        tx.execute_batch(
            "CREATE TABLE archive_info(id TEXT NOT NULL);
             INSERT INTO archive_info(id) VALUES (lower(hex(randomblob(16))));
             CREATE TABLE sources (
                system TEXT PRIMARY KEY, discovery_url TEXT NOT NULL
             ) WITHOUT ROWID;
             CREATE TABLE payloads (
                id INTEGER PRIMARY KEY, hash BLOB NOT NULL UNIQUE, data_zstd BLOB NOT NULL
             );
             CREATE TABLE observations (
                id INTEGER PRIMARY KEY AUTOINCREMENT, system TEXT NOT NULL REFERENCES sources(system),
                feed TEXT NOT NULL, language TEXT NOT NULL, url TEXT NOT NULL,
                observed_at_ms INTEGER NOT NULL, source_at_ms INTEGER, ttl INTEGER,
                version TEXT, envelope_json TEXT NOT NULL,
                payload_id INTEGER NOT NULL REFERENCES payloads(id), http_status INTEGER NOT NULL
             );
             CREATE INDEX observations_time ON observations(observed_at_ms);
             CREATE INDEX observations_system_time ON observations(system, observed_at_ms);
             CREATE INDEX observations_payload ON observations(payload_id);
             CREATE TABLE polls (
                system TEXT NOT NULL REFERENCES sources(system), feed TEXT NOT NULL,
                language TEXT NOT NULL, url TEXT NOT NULL, updated_at_ms INTEGER NOT NULL,
                last_observation_id INTEGER, etag TEXT, modified TEXT, final_url TEXT, source_at_ms INTEGER,
                ttl INTEGER, version TEXT, envelope_json TEXT, payload_id INTEGER REFERENCES payloads(id),
                failures INTEGER NOT NULL DEFAULT 0, retry_at_ms INTEGER,
                PRIMARY KEY (system, feed, language, url)
             ) WITHOUT ROWID;
             CREATE INDEX polls_observation ON polls(last_observation_id);
             CREATE INDEX polls_payload ON polls(payload_id);
             CREATE TRIGGER collect_old_poll_payload AFTER UPDATE OF payload_id ON polls
             WHEN OLD.payload_id != NEW.payload_id BEGIN
                DELETE FROM payloads WHERE id = OLD.payload_id
                 AND NOT EXISTS (SELECT 1 FROM polls WHERE payload_id = OLD.payload_id)
                 AND NOT EXISTS (SELECT 1 FROM observations WHERE payload_id = OLD.payload_id);
             END;",
        )?;
        tx.pragma_update(None, "application_id", APPLICATION_ID)?;
    } else {
        ensure!(
            app == APPLICATION_ID,
            "database belongs to a different application"
        );
        ensure!(
            (1..=SCHEMA_VERSION).contains(&version),
            "unsupported database schema version {version}"
        );
    }
    if version < SCHEMA_VERSION {
        tx.execute_batch(
            "CREATE TABLE pruned_ranges (
                system TEXT NOT NULL, start_ms INTEGER NOT NULL, end_ms INTEGER NOT NULL,
                PRIMARY KEY(system, start_ms), CHECK(start_ms < end_ms)
             ) WITHOUT ROWID;",
        )?;
        if version == 1 {
            // The original day labels always referred to UTC midnight.
            tx.execute_batch(
                "INSERT INTO pruned_ranges(system, start_ms, end_ms)
                 SELECT system, unixepoch(day) * 1000, (unixepoch(day) + 86400) * 1000
                 FROM pruned_days;
                 DROP TABLE pruned_days;",
            )?;
        }
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    }
    tx.commit()?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    Ok(conn)
}

pub(super) fn register(conn: &Connection, system: &str, url: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO sources(system, discovery_url) VALUES (?1, ?2) ON CONFLICT(system) DO NOTHING",
        params![system, url],
    )?;
    let registered: String = conn.query_row(
        "SELECT discovery_url FROM sources WHERE system = ?",
        [system],
        |row| row.get(0),
    )?;
    ensure!(
        registered == url,
        "system {system:?} is bound to a different discovery URL; use another system name"
    );
    Ok(())
}

pub(super) struct Endpoint<'a> {
    pub system: &'a str,
    pub feed: &'a str,
    pub language: &'a str,
    pub url: &'a str,
}

#[derive(Default)]
pub(super) struct Poll {
    pub last_id: Option<i64>,
    pub etag: Option<String>,
    pub modified: Option<String>,
    updated_at_ms: i64,
    ttl: Option<i64>,
    failures: i64,
    retry_at_ms: Option<i64>,
}

impl Poll {
    pub fn due(&self, now_ms: i64, floor_secs: u32) -> bool {
        if let Some(retry) = self.retry_at_ms {
            return now_ms >= retry;
        }
        let interval = self.ttl.unwrap_or_default().max(i64::from(floor_secs));
        self.last_id.is_none()
            || now_ms
                >= self
                    .updated_at_ms
                    .saturating_add(interval.saturating_mul(1000))
    }
}

impl Endpoint<'_> {
    pub fn poll(&self, conn: &Connection) -> Result<Poll> {
        let poll = conn
            .query_row(
                "SELECT p.last_observation_id, p.etag, p.modified, p.updated_at_ms, p.ttl,
                    p.failures, p.retry_at_ms
             FROM polls p
             WHERE p.system = ?1 AND p.feed = ?2 AND p.language = ?3 AND p.url = ?4",
                params![self.system, self.feed, self.language, self.url],
                |r| {
                    Ok(Poll {
                        last_id: r.get(0)?,
                        etag: r.get(1)?,
                        modified: r.get(2)?,
                        updated_at_ms: r.get(3)?,
                        ttl: r.get(4)?,
                        failures: r.get(5)?,
                        retry_at_ms: r.get(6)?,
                    })
                },
            )
            .optional()?;
        Ok(poll.unwrap_or_default())
    }

    pub fn failure(
        &self,
        conn: &Connection,
        poll: &Poll,
        now_ms: i64,
        floor_secs: u32,
        retry_ms: Option<i64>,
    ) -> Result<()> {
        let delay = i64::from(floor_secs).max(1) * (1 << poll.failures.clamp(0, 8));
        let retry_at_ms = now_ms
            .saturating_add(delay.min(3600).max(i64::from(floor_secs)) * 1000)
            .max(retry_ms.unwrap_or_default());
        conn.execute(
            "INSERT INTO polls(system, feed, language, url, updated_at_ms, failures, retry_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)
             ON CONFLICT(system, feed, language, url) DO UPDATE SET updated_at_ms = excluded.updated_at_ms,
                failures = polls.failures + 1, retry_at_ms = excluded.retry_at_ms
             WHERE excluded.updated_at_ms >= polls.updated_at_ms",
            params![self.system, self.feed, self.language, self.url, now_ms, retry_at_ms],
        )?;
        Ok(())
    }

    pub fn record(&self, conn: &mut Connection, fetch: Fetch<'_>) -> Result<i64> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        match fetch.body {
            Body::Document { data, envelope } => {
                let bytes = serde_json::to_vec(data)?;
                let hash = Sha256::digest(&bytes);
                let existing = tx
                    .query_row(
                        "SELECT id FROM payloads WHERE hash = ?1",
                        [hash.as_slice()],
                        |r| r.get::<_, i64>(0),
                    )
                    .optional()?;
                let payload_id = match existing {
                    Some(id) => id,
                    None => {
                        let compressed = zstd::stream::encode_all(Cursor::new(bytes), 3)?;
                        tx.execute(
                            "INSERT INTO payloads(hash, data_zstd) VALUES (?1, ?2)",
                            params![hash.as_slice(), compressed],
                        )?;
                        tx.last_insert_rowid()
                    }
                };
                tx.execute(
                    "INSERT INTO observations(system, feed, language, url, observed_at_ms, source_at_ms,
                        ttl, version, envelope_json, payload_id, http_status)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![self.system, self.feed, self.language, fetch.url, fetch.observed_at_ms,
                        gbfs_time_ms(&envelope["last_updated"]), envelope["ttl"].as_i64().filter(|ttl| *ttl >= 0),
                        envelope["version"].as_str(), serde_json::to_string(envelope)?, payload_id, fetch.status],
                )?;
            }
            Body::Unmodified(id) => {
                let count = tx.execute(
                    "INSERT INTO observations(system, feed, language, url, observed_at_ms, source_at_ms,
                        ttl, version, envelope_json, payload_id, http_status)
                     SELECT system, feed, language, ?1, ?2, source_at_ms, ttl, version, envelope_json,
                        payload_id, 304 FROM (
                           SELECT system, feed, language, source_at_ms, ttl, version, envelope_json, payload_id
                           FROM polls WHERE last_observation_id = ?3
                           UNION ALL SELECT system, feed, language, source_at_ms, ttl, version, envelope_json, payload_id
                           FROM observations WHERE id = ?3 LIMIT 1
                        )",
                    params![fetch.url, fetch.observed_at_ms, id],
                )?;
                ensure!(
                    count == 1,
                    "conditional response referenced a missing snapshot"
                );
            }
        }
        let id = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO polls(system, feed, language, url, updated_at_ms, last_observation_id, etag, modified,
                final_url, source_at_ms, ttl, version, envelope_json, payload_id)
             SELECT system, feed, language, :url, observed_at_ms, id, :etag, :modified,
                url, source_at_ms, ttl, version, envelope_json, payload_id FROM observations WHERE id = :id
             ON CONFLICT(system, feed, language, url) DO UPDATE SET
                updated_at_ms = excluded.updated_at_ms, last_observation_id = excluded.last_observation_id,
                etag = excluded.etag, modified = excluded.modified, final_url = excluded.final_url,
                source_at_ms = excluded.source_at_ms, ttl = excluded.ttl, version = excluded.version,
                envelope_json = excluded.envelope_json, payload_id = excluded.payload_id, failures = 0, retry_at_ms = NULL
             WHERE excluded.updated_at_ms >= polls.updated_at_ms",
            named_params! {":url": self.url, ":id": id, ":etag": fetch.etag, ":modified": fetch.modified},
        )?;
        tx.commit()?;
        Ok(id)
    }
}

pub(super) enum Body<'a> {
    Document {
        data: &'a Value,
        envelope: &'a Value,
    },
    Unmodified(i64),
}

pub(super) struct Fetch<'a> {
    pub body: Body<'a>,
    pub observed_at_ms: i64,
    pub url: &'a str,
    pub status: u16,
    pub etag: Option<&'a str>,
    pub modified: Option<&'a str>,
}

pub(super) fn cached_data(conn: &Connection, observation_id: i64) -> Result<(String, Value)> {
    let (url, blob): (String, Vec<u8>) = conn.query_row(
        "SELECT o.url, p.data_zstd FROM (
            SELECT final_url AS url, payload_id FROM polls WHERE last_observation_id = ?1
            UNION ALL SELECT url, payload_id FROM observations WHERE id = ?1 LIMIT 1
         ) o JOIN payloads p ON p.id = o.payload_id",
        [observation_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let data = zstd::stream::decode_all(blob.as_slice())?;
    Ok((url, serde_json::from_slice(&data)?))
}

pub(crate) fn gbfs_time_ms(value: &Value) -> Option<i64> {
    if let Some(secs) = value.as_i64() {
        return secs.checked_mul(1000);
    }
    DateTime::parse_from_rfc3339(value.as_str()?)
        .ok()
        .map(|dt| dt.timestamp_millis())
}

/// Portions of this partition archived and removed under an earlier calendar.
/// A backdated observation in those ranges makes republication incomplete.
pub(crate) fn prior_pruned_ranges(
    conn: &Connection,
    system: &str,
    start_ms: i64,
    end_ms: i64,
) -> Result<Vec<[i64; 2]>> {
    // Seals never overlap. The last seal starting before the partition and
    // those starting within it are the only candidates, regardless of history.
    let mut stmt = conn.prepare(
        "SELECT max(p.start_ms, ?2), min(p.end_ms, ?3),
                EXISTS(SELECT 1 FROM observations o WHERE o.system = p.system
                       AND o.observed_at_ms >= max(p.start_ms, ?2)
                       AND o.observed_at_ms < min(p.end_ms, ?3))
         FROM pruned_ranges p
         WHERE p.system = ?1 AND ?2 < ?3 AND p.end_ms > ?2 AND p.start_ms < ?3
           AND p.start_ms >= coalesce((
             SELECT start_ms FROM pruned_ranges WHERE system = ?1 AND start_ms <= ?2
             ORDER BY start_ms DESC LIMIT 1
           ), ?2)
         ORDER BY p.start_ms",
    )?;
    let mut rows = stmt.query(params![system, start_ms, end_ms])?;
    let mut coverage = Vec::<[i64; 2]>::new();
    while let Some(row) = rows.next()? {
        let start = row.get(0)?;
        let end = row.get(1)?;
        ensure!(
            !row.get::<_, bool>(2)?,
            "backdated observation within previously pruned range [{start}, {end})"
        );
        match coverage.last_mut() {
            Some(previous) if previous[1] == start => previous[1] = end,
            _ => coverage.push([start, end]),
        }
    }
    Ok(coverage)
}

/// Remove the acknowledged portion of an observation day. Current endpoint state
/// keeps its own reference to the most recent payload, including the discovery catalog.
pub(crate) fn prune_day(
    conn: &mut Connection,
    system: &str,
    start_ms: i64,
    end_ms: i64,
    through_id: i64,
) -> Result<usize> {
    ensure!(start_ms < end_ms, "invalid pruning range");
    let bounds = params![system, start_ms, end_ms, through_id];
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let previous = prior_pruned_ranges(&tx, system, start_ms, end_ms)?;
    let newer: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM observations WHERE system = ?1
         AND observed_at_ms >= ?2 AND observed_at_ms < ?3 AND id > ?4)",
        bounds,
        |row| row.get(0),
    )?;
    ensure!(
        !newer,
        "partition has newer observations; export it again before pruning"
    );
    let mut cursor = start_ms;
    for [start, end] in previous.into_iter().chain([[end_ms, end_ms]]) {
        if cursor < start {
            tx.execute(
                "INSERT INTO pruned_ranges(system, start_ms, end_ms) VALUES (?1, ?2, ?3)",
                params![system, cursor, start],
            )?;
        }
        cursor = end;
    }
    tx.execute_batch("CREATE TEMP TABLE prune_candidates (id INTEGER PRIMARY KEY);")?;
    tx.execute(
        "INSERT INTO prune_candidates SELECT DISTINCT payload_id FROM observations
         WHERE system = ?1 AND observed_at_ms >= ?2 AND observed_at_ms < ?3 AND id <= ?4",
        bounds,
    )?;
    let deleted = tx.execute(
        "DELETE FROM observations WHERE system = ?1 AND observed_at_ms >= ?2
         AND observed_at_ms < ?3 AND id <= ?4",
        bounds,
    )?;
    tx.execute_batch(
        "DELETE FROM payloads WHERE id IN (SELECT id FROM prune_candidates)
         AND NOT EXISTS (SELECT 1 FROM polls WHERE polls.payload_id = payloads.id)
         AND NOT EXISTS (SELECT 1 FROM observations WHERE observations.payload_id = payloads.id);
         DROP TABLE prune_candidates;",
    )?;
    tx.commit()?;
    reclaim_free_pages(conn).context("observations pruned; reclaiming unused SQLite pages")?;
    Ok(deleted)
}

fn reclaim_free_pages(conn: &Connection) -> Result<()> {
    if conn.pragma_query_one::<i64>(None, "auto_vacuum")? == 2 {
        let free_pages: i64 = conn.pragma_query_one(None, "freelist_count")?;
        let mut vacuum = conn.prepare("PRAGMA main.incremental_vacuum(256)")?;
        // Release the write lock between chunks and keep the WAL bounded. The
        // pragma emits one row per reclaimed page; step it through completion.
        for _ in (0..free_pages).step_by(256) {
            let mut rows = vacuum.query([])?;
            if rows.next()?.is_none() {
                break;
            }
            while rows.next()?.is_some() {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn changing_envelopes_share_a_payload_and_pruning_retains_conditional_state() -> Result<()> {
        let mut conn = open(Path::new(":memory:"))?;
        let url = "https://example.test/gbfs";
        register(&conn, "demo", url)?;
        let feed = Endpoint {
            system: "demo",
            feed: "station_status",
            language: "",
            url,
        };
        let data = json!({"stations": [{"station_id": "012"}]});
        let record = |conn: &mut Connection, time_ms, updated, data: &Value| {
            feed.record(
                conn,
                Fetch {
                    body: Body::Document {
                        data,
                        envelope: &json!({"last_updated": updated, "ttl": 60, "custom": "kept"}),
                    },
                    observed_at_ms: time_ms,
                    status: 200,
                    url,
                    etag: Some("v1"),
                    modified: None,
                },
            )
        };
        let first = record(&mut conn, 1, 1, &data)?;
        let second = record(&mut conn, 2, 2, &data)?;
        let (visits, payloads, latest): (i64, i64, i64) = conn.query_row(
            "SELECT COUNT(*), COUNT(DISTINCT payload_id), MAX(source_at_ms) FROM observations",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        assert_eq!((visits, payloads, latest), (2, 1, 2000));
        assert!(prune_day(&mut conn, "demo", 0, 86_400_000, first).is_err());
        assert_eq!(prune_day(&mut conn, "demo", 0, 86_400_000, second)?, 2);
        let state = feed.poll(&conn)?;
        assert_eq!(state.last_id, Some(second));
        assert_eq!(state.etag.as_deref(), Some("v1"));
        assert!(!state.due(60_001, 30));
        assert!(state.due(60_002, 30));
        assert_eq!(cached_data(&conn, second)?.1, data);
        let third = feed.record(
            &mut conn,
            Fetch {
                body: Body::Unmodified(second),
                observed_at_ms: 86_400_000,
                status: 304,
                url,
                etag: Some("v1"),
                modified: None,
            },
        )?;
        assert!(third > second);
        let counts: (i64, String, i64) = conn.query_row(
            "SELECT source_at_ms, json_extract(envelope_json, '$.custom'), http_status FROM observations",
            [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        assert_eq!(counts, (2000, "kept".to_string(), 304));
        assert_eq!(
            prune_day(&mut conn, "demo", 86_400_000, 172_800_000, third)?,
            1
        );
        record(&mut conn, 172_800_000, 3, &json!({"stations": []}))?;
        let remaining: i64 = conn.query_row("SELECT COUNT(*) FROM payloads", [], |r| r.get(0))?;
        assert_eq!(remaining, 1);
        Ok(())
    }

    #[test]
    fn migration_preserves_the_exact_utc_ranges_of_legacy_deletions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("legacy.sqlite");
        let conn = Connection::open(&path)?;
        conn.pragma_update(None, "application_id", APPLICATION_ID)?;
        conn.execute_batch(
            "CREATE TABLE observations(system TEXT, observed_at_ms INTEGER);
             CREATE TABLE pruned_days(system TEXT, day TEXT, PRIMARY KEY(system, day));
             INSERT INTO pruned_days VALUES ('demo','1970-01-02');
             PRAGMA user_version = 1;",
        )?;
        drop(conn);
        let conn = open(&path)?;
        assert_eq!(
            prior_pruned_ranges(&conn, "demo", 86_399_999, 86_400_001)?,
            [[86_400_000, 86_400_001]]
        );
        assert_eq!(
            prior_pruned_ranges(&conn, "demo", 172_799_999, 172_800_001)?,
            [[172_799_999, 172_800_000]]
        );
        assert!(prior_pruned_ranges(&conn, "demo", 172_800_000, 259_200_000)?.is_empty());
        assert!(prior_pruned_ranges(&conn, "demo", 0, 86_400_000)?.is_empty());
        assert!(prior_pruned_ranges(&conn, "other", 0, 259_200_000)?.is_empty());
        Ok(())
    }

    #[test]
    fn pruning_seals_gaps_and_protects_backdated_observations() -> Result<()> {
        let mut conn = open(Path::new(":memory:"))?;
        register(&conn, "demo", "https://example.test/gbfs")?;
        let endpoint = Endpoint {
            system: "demo",
            feed: "stations",
            language: "",
            url: "https://example.test/stations",
        };
        let record = |conn: &mut Connection, observed_at_ms| {
            endpoint.record(
                conn,
                Fetch {
                    body: Body::Document {
                        data: &json!({}),
                        envelope: &json!({"ttl":60}),
                    },
                    observed_at_ms,
                    status: 200,
                    url: endpoint.url,
                    etag: None,
                    modified: None,
                },
            )
        };
        conn.execute_batch("INSERT INTO pruned_ranges VALUES ('demo',5,10),('demo',12,18);")?;
        record(&mut conn, 10)?;
        let last = record(&mut conn, 19)?;
        assert_eq!(
            prior_pruned_ranges(&conn, "demo", 8, 21)?,
            [[8, 10], [12, 18]]
        );
        assert_eq!(prune_day(&mut conn, "demo", 8, 21, last)?, 2);
        assert_eq!(prior_pruned_ranges(&conn, "demo", 0, 30)?, [[5, 21]]);
        let late = record(&mut conn, 18)?;
        assert!(prior_pruned_ranges(&conn, "demo", 8, 21).is_err());
        assert!(prune_day(&mut conn, "demo", 8, 21, late).is_err());
        let remaining: i64 =
            conn.query_row("SELECT count(*) FROM observations", [], |r| r.get(0))?;
        assert_eq!(remaining, 1);
        Ok(())
    }

    #[test]
    fn new_staging_files_return_unused_pages_after_pruning() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("stage.sqlite");
        let mut conn = open(&path)?;
        register(&conn, "demo", "https://example.test/gbfs")?;
        conn.execute_batch(
            "INSERT INTO payloads(id, hash, data_zstd) VALUES(1, X'01', zeroblob(2097152));
             INSERT INTO observations(id,system,feed,language,url,observed_at_ms,envelope_json,payload_id,http_status)
             VALUES(1,'demo','station_status','','https://example.test/status',0,'{}',1,200);
             PRAGMA wal_checkpoint(TRUNCATE);",
        )?;
        let original_bytes = path.metadata()?.len();
        assert_eq!(prune_day(&mut conn, "demo", 0, 86_400_000, 1)?, 1);
        drop(conn);
        assert!(path.metadata()?.len() + 2_000_000 <= original_bytes);
        Ok(())
    }

    #[test]
    fn backoff_survives_reopening_and_source_identity_is_immutable() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("stage.db");
        let url = "https://example.test/feed";
        let conn = open(&path)?;
        register(&conn, "demo", url)?;
        assert!(register(&conn, "demo", "https://elsewhere.test/feed").is_err());
        let feed = Endpoint {
            system: "demo",
            feed: "gbfs",
            language: "",
            url,
        };
        let poll = feed.poll(&conn)?;
        feed.failure(&conn, &poll, 1234, 30, Some(99_999))?;
        drop(conn);
        let conn = open(&path)?;
        let poll = feed.poll(&conn)?;
        assert!(!poll.due(99_998, 30));
        assert!(poll.due(99_999, 30));
        Ok(())
    }
}
