use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{db, export, schedule::Schedule, storage::Storage};

const FORMAT_VERSION: u32 = 1;

#[derive(PartialEq, Serialize, Deserialize)]
struct Manifest {
    format_version: u32,
    archive_id: String,
    system: String,
    date: String,
    #[serde(default)]
    timezone: Option<String>,
    #[serde(default)]
    start_ms: Option<i64>,
    #[serde(default)]
    end_ms: Option<i64>,
    /// A timezone change can leave part of a local date only in older archives.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    previously_pruned_ranges_ms: Vec<[i64; 2]>,
    through_observation_id: i64,
    observations: u64,
    #[serde(default)]
    table_rows: BTreeMap<String, u64>,
    files: Vec<Artifact>,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct Artifact {
    table: String,
    file: String,
    rows: u64,
    bytes: u64,
    sha256: String,
}

#[derive(Debug)]
struct Partition {
    system: String,
    date: NaiveDate,
    start_ms: i64,
    end_ms: i64,
    last_id: i64,
    observations: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Retention {
    Days(u32),
    Forever,
}

impl Default for Retention {
    fn default() -> Self {
        Self::Days(3)
    }
}

impl std::str::FromStr for Retention {
    type Err = String;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        if input == "forever" {
            return Ok(Self::Forever);
        }
        input
            .parse::<u32>()
            .map(Self::Days)
            .map_err(|_| "use a nonnegative number of days or 'forever'".to_owned())
    }
}

impl Retention {
    fn expired(self, end_ms: i64, now: DateTime<Utc>) -> bool {
        match self {
            Self::Forever => false,
            Self::Days(days) => {
                end_ms
                    <= now
                        .timestamp_millis()
                        .saturating_sub(i64::from(days) * 86_400_000)
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Selection<'a> {
    pub system: Option<&'a str>,
    pub date: Option<NaiveDate>,
    /// Exclusive local calendar date. None also includes the current, open day.
    pub before: Option<NaiveDate>,
    pub schedule: Schedule,
    pub retention: Retention,
    pub force: bool,
}

/// Stable per-database lock serializes publishers without blocking collection.
fn export_lock(db_path: &Path) -> Result<File> {
    let mut name = db_path.canonicalize()?.into_os_string();
    name.push(".export.lock");
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(name)?;
    file.try_lock()
        .context("acquiring export lock (another export may be running)")?;
    Ok(file)
}

pub(crate) fn run(
    conn: &mut Connection,
    db_path: &Path,
    storage: &dyn Storage,
    selection: &Selection<'_>,
    now: DateTime<Utc>,
) -> Result<()> {
    let _lock = export_lock(db_path)?;
    if let (Some(date), Some(before)) = (selection.date, selection.before) {
        ensure!(
            date < before,
            "the selected date is still open under this batch schedule"
        );
    }
    let (start, mut end) = match selection.date {
        Some(day) => selection.schedule.bounds(day)?,
        None => (i64::MIN, i64::MAX),
    };
    if let Some(before) = selection.before {
        end = end.min(selection.schedule.bounds(before)?.0);
    }
    let archive_id: String = conn.query_row("SELECT id FROM archive_info", [], |row| row.get(0))?;
    let systems = conn
        .prepare("SELECT system FROM sources WHERE ?1 IS NULL OR system = ?1 ORDER BY system")?
        .query_map([selection.system], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut attempted = 0_u64;
    let mut failures = 0_u64;
    for system in systems {
        let mut cursor = start;
        while cursor < end {
            // Seek to the next populated day using the system/time index. A long outage
            // adds no empty-day scans and a backlog adds no in-memory list of partitions.
            let earliest: Option<i64> = conn.query_row(
                "SELECT min(observed_at_ms) FROM observations
                 WHERE system = ?1 AND observed_at_ms >= ?2 AND observed_at_ms < ?3",
                params![system, cursor, end],
                |r| r.get(0),
            )?;
            let Some(first) = earliest else { break };
            let date = selection.schedule.date_at(first)?;
            let (start_ms, end_ms) = selection.schedule.bounds(date)?;
            ensure!(
                start_ms <= first && first < end_ms,
                "invalid calendar interval for {date}"
            );
            cursor = end_ms;
            let (last_id, observations): (i64, i64) = conn.query_row(
                "SELECT max(id), count(*) FROM observations
                 WHERE system = ?1 AND observed_at_ms >= ?2 AND observed_at_ms < ?3",
                params![system, start_ms, end_ms],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let part = Partition {
                system: system.clone(),
                date,
                start_ms,
                end_ms,
                last_id,
                observations: observations.try_into()?,
            };
            attempted += 1;
            if let Err(err) = publish(conn, storage, &part, &archive_id, selection, now) {
                eprintln!("Export failed for {system} on {date}: {err:#}");
                failures += 1;
            }
        }
    }
    if attempted == 0 {
        println!("No staged observations match the selected dates and system.");
    }
    ensure!(failures == 0, "{failures} of {attempted} partitions failed");
    Ok(())
}

pub(crate) fn valid_system(system: &str) -> bool {
    (1..=128).contains(&system.len())
        && system
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

fn publish(
    conn: &mut Connection,
    storage: &dyn Storage,
    part: &Partition,
    archive_id: &str,
    selection: &Selection<'_>,
    now: DateTime<Utc>,
) -> Result<()> {
    ensure!(valid_system(&part.system), "invalid archive system name");
    let date = part.date.to_string();
    let prior_ranges = db::prior_pruned_ranges(conn, &part.system, part.start_ms, part.end_ms)?;
    let timezone = selection.schedule.timezone;
    let prefix = if timezone == Tz::UTC {
        format!("system={}/date={date}", part.system)
    } else {
        format!(
            "timezone={}/system={}/date={date}",
            timezone.name().replace('/', "."),
            part.system
        )
    };
    let key = format!("{prefix}/manifest.json");
    let expired = selection.retention.expired(part.end_ms, now);
    if let Some(bytes) = storage.manifest(&key)? {
        let previous: Manifest =
            serde_json::from_slice(&bytes).context("reading manifest format")?;
        let same_bounds = match (&previous.timezone, previous.start_ms, previous.end_ms) {
            (None, None, None) => timezone == Tz::UTC, // Original UTC archives.
            (Some(zone), Some(start), Some(end)) => {
                zone == timezone.name() && start == part.start_ms && end == part.end_ms
            }
            _ => false,
        };
        ensure!(
            previous.archive_id == archive_id
                && previous.system == part.system
                && previous.date == date
                && previous.format_version == FORMAT_VERSION
                && same_bounds,
            "destination contains a partition from a different archive, timezone or format"
        );
        ensure!(
            previous.previously_pruned_ranges_ms == prior_ranges,
            "the destination already describes different retained history; use a fresh output prefix to archive the remaining observations without replacing that manifest"
        );
        ensure!(
            previous.through_observation_id <= part.last_id
                && previous.observations <= part.observations,
            "existing manifest is newer than this SQLite partition"
        );
        if !selection.force
            && previous.through_observation_id == part.last_id
            && previous.observations == part.observations
            && let Some(file) = previous.archive_file()
        {
            if !expired {
                println!("Current {key}");
                return Ok(());
            }
            if storage.verify(&format!("{prefix}/{}", file.file), file.bytes, &file.sha256)? {
                return prune_verified(conn, part);
            }
            eprintln!("Repairing missing or damaged Parquet file for {key}");
        }
    }

    let dir = tempfile::tempdir().context("creating Parquet staging directory")?;
    let parts = export::write_day(
        conn,
        &part.system,
        part.start_ms,
        part.end_ms,
        part.last_id,
        dir.path(),
    )?;
    ensure!(
        parts
            .iter()
            .any(|p| p.name == "observations.parquet" && p.rows == part.observations),
        "exported observation count differs from selected input"
    );
    let packed = export::pack_day(dir.path(), &parts)?;
    let table_rows = parts
        .into_iter()
        .map(|p| (p.name.trim_end_matches(".parquet").to_owned(), p.rows))
        .collect();
    let path = dir.path().join(packed.name);
    let mut hash = Sha256::new();
    let bytes = io::copy(&mut File::open(&path)?, &mut hash)?;
    let sha256 = hex::encode(hash.finalize());
    let file = format!("archive-{sha256}.parquet");
    storage
        .put(&format!("{prefix}/{file}"), &path)
        .with_context(|| format!("writing {file}"))?;
    let manifest = Manifest {
        format_version: FORMAT_VERSION,
        archive_id: archive_id.to_owned(),
        system: part.system.clone(),
        date,
        timezone: Some(timezone.name().to_owned()),
        start_ms: Some(part.start_ms),
        end_ms: Some(part.end_ms),
        previously_pruned_ranges_ms: prior_ranges,
        through_observation_id: part.last_id,
        observations: part.observations,
        table_rows,
        files: vec![Artifact {
            table: "archive".into(),
            file,
            rows: packed.rows,
            bytes,
            sha256,
        }],
    };
    let path = dir.path().join("manifest.json");
    fs::write(&path, serde_json::to_vec_pretty(&manifest)?)?;
    storage.put(&key, &path).context("committing manifest")?;
    println!("Published {key} ({} observations)", part.observations);
    if expired {
        let saved = storage
            .manifest(&key)?
            .context("published manifest is missing")?;
        ensure!(
            serde_json::from_slice::<Manifest>(&saved)? == manifest,
            "published manifest readback differs"
        );
        let artifact = &manifest.files[0];
        ensure!(
            storage.verify(
                &format!("{prefix}/{}", artifact.file),
                artifact.bytes,
                &artifact.sha256
            )?,
            "published Parquet failed size or SHA-256 verification"
        );
        prune_verified(conn, part)?;
    }
    Ok(())
}

impl Manifest {
    fn archive_file(&self) -> Option<&Artifact> {
        let [file] = self.files.as_slice() else {
            return None;
        };
        let valid = file.table == "archive"
            && file.bytes > 0
            && file.sha256.len() == 64
            && file.sha256.bytes().all(|b| b.is_ascii_hexdigit())
            && file.file == format!("archive-{}.parquet", file.sha256)
            && self.table_rows.get("observations") == Some(&self.observations);
        valid.then_some(file)
    }
}

fn prune_verified(conn: &mut Connection, part: &Partition) -> Result<()> {
    let removed = db::prune_day(conn, &part.system, part.start_ms, part.end_ms, part.last_id)?;
    println!(
        "Verified and pruned {removed} staged observations for {} on {}",
        part.system, part.date
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Body, Endpoint, Fetch};
    use crate::storage;
    use serde_json::json;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    struct Fixture {
        dir: tempfile::TempDir,
        path: std::path::PathBuf,
        conn: Connection,
    }

    impl Fixture {
        fn new() -> Result<Self> {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("data.sqlite");
            let conn = db::open(&path)?;
            db::register(&conn, "example", "https://example.org/discovery")?;
            Ok(Self { dir, path, conn })
        }

        fn destination(&self) -> Result<Box<dyn Storage>> {
            storage::open(self.dir.path().join("output").to_str().unwrap())
        }

        fn record(&mut self, time: &str, n: u32) -> Result<()> {
            let endpoint = Endpoint {
                system: "example",
                feed: "station_status",
                language: "en",
                url: "https://example.org/status",
            };
            endpoint.record(
                &mut self.conn,
                Fetch {
                    body: Body::Document {
                        data: &json!({"stations":[{"station_id":"a","num_bikes_available":n}]}),
                        envelope: &json!({"version":"2.3"}),
                    },
                    observed_at_ms: utc(time).timestamp_millis(),
                    url: endpoint.url,
                    status: 200,
                    etag: None,
                    modified: None,
                },
            )?;
            Ok(())
        }

        fn run(
            &mut self,
            storage: &dyn Storage,
            when: &str,
            selection: &Selection<'_>,
        ) -> Result<()> {
            run(&mut self.conn, &self.path, storage, selection, utc(when))
        }

        fn count(&self) -> Result<i64> {
            Ok(self
                .conn
                .query_row("SELECT count(*) FROM observations", [], |r| r.get(0))?)
        }
    }

    struct RejectManifest(Box<dyn Storage>);

    impl Storage for RejectManifest {
        fn manifest(&self, key: &str) -> Result<Option<Vec<u8>>> {
            self.0.manifest(key)
        }
        fn verify(&self, key: &str, bytes: u64, hash: &str) -> Result<bool> {
            self.0.verify(key, bytes, hash)
        }
        fn put(&self, key: &str, source: &Path) -> Result<()> {
            ensure!(
                !key.ends_with("manifest.json"),
                "simulated manifest failure"
            );
            self.0.put(key, source)
        }
    }

    const KEY: &str = "timezone=America.Chicago/system=example/date=2026-12-03/manifest.json";

    #[test]
    fn failed_publication_preserves_manifest_and_staging_until_retry() -> Result<()> {
        let mut f = Fixture::new()?;
        let dest = f.destination()?;
        let query = Selection::default();
        f.record("2026-12-03T12:00:00Z", 2)?;
        f.run(dest.as_ref(), "2026-12-04T09:00:00Z", &query)?;
        let before = dest.manifest(KEY)?.unwrap();
        f.record("2026-12-03T13:00:00Z", 1)?;
        let failing = RejectManifest(f.destination()?);
        assert!(f.run(&failing, "2026-12-10T09:00:00Z", &query).is_err());
        assert_eq!(dest.manifest(KEY)?.unwrap(), before);
        assert_eq!(f.count()?, 2);
        f.run(dest.as_ref(), "2026-12-10T09:00:00Z", &query)?;
        assert_eq!(f.count()?, 0);
        let committed: Manifest = serde_json::from_slice(&dest.manifest(KEY)?.unwrap())?;
        assert_eq!(committed.observations, 2);
        f.record("2026-12-03T15:00:00Z", 0)?;
        assert!(
            f.run(dest.as_ref(), "2026-12-10T09:00:00Z", &query)
                .is_err()
        );
        assert_eq!(f.count()?, 1);
        Ok(())
    }

    #[test]
    fn expiration_checks_destination_bytes_and_repairs_a_damaged_archive() -> Result<()> {
        let mut f = Fixture::new()?;
        let dest = f.destination()?;
        let query = Selection::default();
        f.record("2026-12-04T05:59:59Z", 3)?; // Last second of Dec 3 in Chicago.
        f.record("2026-12-04T06:00:00Z", 4)?;
        f.run(dest.as_ref(), "2026-12-07T05:59:59Z", &query)?;
        assert_eq!(f.count()?, 2);
        let published: Manifest = serde_json::from_slice(&dest.manifest(KEY)?.unwrap())?;
        assert_eq!(published.observations, 1);
        let file = published.archive_file().unwrap();
        let artifact = f
            .dir
            .path()
            .join("output")
            .join(KEY)
            .with_file_name(&file.file);
        let mut bad = fs::read(&artifact)?;
        bad[0] ^= 1;
        fs::write(&artifact, &bad)?;
        // A successful PUT of the repaired object alone does not authorize pruning.
        let failing = RejectManifest(f.destination()?);
        assert!(f.run(&failing, "2026-12-07T06:00:00Z", &query).is_err());
        assert_eq!(f.count()?, 2);
        assert_ne!(fs::read(&artifact)?, bad);
        // Current, intact objects can be retired without uploading another manifest.
        f.run(&failing, "2026-12-07T06:00:00Z", &query)?;
        assert_eq!(f.count()?, 1);
        let previous = Selection {
            retention: Retention::Forever,
            ..Selection::default()
        };
        f.run(dest.as_ref(), "2026-12-20T10:00:00Z", &previous)?;
        assert_eq!(f.count()?, 1);
        Ok(())
    }

    #[test]
    fn change_from_pruned_utc_to_chicago_archives_the_transition_hours() -> Result<()> {
        let mut f = Fixture::new()?;
        let dest = f.destination()?;
        f.record("2026-12-03T12:00:00Z", 1)?;
        f.record("2026-12-04T01:00:00Z", 2)?; // Dec 3 in Chicago, Dec 4 in UTC.
        f.record("2026-12-04T12:00:00Z", 3)?;
        let utc_dec3 = Selection {
            date: Some("2026-12-03".parse()?),
            schedule: Schedule {
                timezone: Tz::UTC,
                ..Default::default()
            },
            ..Default::default()
        };
        f.run(dest.as_ref(), "2026-12-10T09:00:00Z", &utc_dec3)?;
        let old_key = "system=example/date=2026-12-03/manifest.json";
        let old = dest.manifest(old_key)?.unwrap();
        assert_eq!(f.count()?, 2);
        f.run(dest.as_ref(), "2026-12-10T09:00:00Z", &Selection::default())?;
        assert_eq!(f.count()?, 0);
        assert_eq!(dest.manifest(old_key)?.unwrap(), old);
        let transition: Manifest = serde_json::from_slice(&dest.manifest(KEY)?.unwrap())?;
        assert_eq!(transition.observations, 1);
        assert_eq!(
            transition.previously_pruned_ranges_ms,
            vec![[
                utc("2026-12-03T06:00:00Z").timestamp_millis(),
                utc("2026-12-04T00:00:00Z").timestamp_millis(),
            ]]
        );
        Ok(())
    }

    #[test]
    fn cleanup_requires_a_successful_readback_even_after_both_writes() -> Result<()> {
        struct Unverifiable(Box<dyn Storage>);
        impl Storage for Unverifiable {
            fn manifest(&self, key: &str) -> Result<Option<Vec<u8>>> {
                self.0.manifest(key)
            }
            fn put(&self, key: &str, source: &Path) -> Result<()> {
                self.0.put(key, source)
            }
            fn verify(&self, _: &str, _: u64, _: &str) -> Result<bool> {
                Ok(false)
            }
        }
        let mut f = Fixture::new()?;
        f.record("2026-12-03T10:00:00Z", 3)?;
        let dest = Unverifiable(f.destination()?);
        assert!(
            f.run(&dest, "2026-12-10T09:00:00Z", &Selection::default())
                .is_err()
        );
        assert!(dest.manifest(KEY)?.is_some());
        assert_eq!(f.count()?, 1);
        Ok(())
    }
}
