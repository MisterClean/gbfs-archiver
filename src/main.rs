mod db;
mod export;
mod ingest;
mod publish;
mod schedule;
mod storage;

use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use crate::publish::Retention;
use crate::schedule::Schedule;
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use chrono_tz::Tz;
use clap::{Args, Parser, Subcommand};
use rusqlite::{Connection, OptionalExtension};

const DIVVY_URL: &str = "https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json";

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// SQLite staging database on a persistent local filesystem.
    #[arg(
        long,
        global = true,
        env = "GBFS_DB",
        default_value = "data/gbfs.sqlite"
    )]
    db: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Fetch one observation of each selected feed. Defaults to Chicago Divvy.
    Collect(SourceArgs),
    /// Poll continuously and publish completed local calendar days at the batch time.
    Watch {
        #[command(flatten)]
        source: SourceArgs,
        /// Daily publication time in the batch timezone, as HH:MM.
        #[arg(long, env = "GBFS_BATCH_TIME", default_value = "03:00", value_parser = parse_time)]
        batch_time: NaiveTime,
        #[command(flatten)]
        output: OutputArgs,
    },
    /// Publish staged observations as Parquet. Includes today unless restricted.
    Export {
        /// Export only this system alias.
        #[arg(long)]
        system: Option<String>,
        /// Export only this date in the batch timezone (YYYY-MM-DD).
        #[arg(long)]
        date: Option<NaiveDate>,
        /// Only export completed local calendar days.
        #[arg(long)]
        closed_only: bool,
        /// Rewrite even if the destination manifest matches the SQLite high-water mark.
        #[arg(long)]
        force: bool,
        #[command(flatten)]
        output: OutputArgs,
    },
}

#[derive(Args)]
struct SourceArgs {
    /// Stable system alias. Required when supplying a custom discovery URL.
    #[arg(long, env = "GBFS_SYSTEM", value_parser = system_name)]
    system: Option<String>,
    /// HTTP(S) URL of the GBFS autodiscovery document.
    #[arg(long, env = "GBFS_URL", requires = "system")]
    url: Option<String>,
    /// Language for a localized catalog (default: en, then first available).
    #[arg(long)]
    language: Option<String>,
    /// Feed names to collect, comma-separated or repeated (default: all).
    #[arg(long = "feed", value_delimiter = ',')]
    feeds: Vec<String>,
    /// Minimum watch interval per endpoint in seconds. Feed TTL can increase it.
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u32).range(1..))]
    min_interval: u32,
}

fn system_name(input: &str) -> Result<String, String> {
    if publish::valid_system(input) {
        Ok(input.to_owned())
    } else {
        Err("use 1–128 ASCII letters, digits, dots, hyphens or underscores".into())
    }
}

impl SourceArgs {
    fn resolve(self, conn: &Connection) -> Result<ingest::Source> {
        let system = self.system.unwrap_or_else(|| "divvy".to_owned());
        let discovery_url = match self.url {
            Some(url) => url,
            None => conn
                .query_row(
                    "SELECT discovery_url FROM sources WHERE system = ?",
                    [&system],
                    |r| r.get(0),
                )
                .optional()?
                .or_else(|| (system == "divvy").then(|| DIVVY_URL.to_owned()))
                .context("unknown system; supply --url with its discovery URL")?,
        };
        let discovery_url =
            ingest::http_url(url::Url::parse(&discovery_url).context("invalid discovery URL")?)?;
        db::register(conn, &system, discovery_url.as_str())?;
        Ok(ingest::Source {
            system,
            discovery_url,
            feeds: self.feeds,
            language: self.language,
            min_interval_secs: self.min_interval,
        })
    }
}

#[derive(Args)]
struct OutputArgs {
    /// Destination directory or object store prefix (s3://, gs://, az://).
    #[arg(long, env = "GBFS_OUTPUT", default_value = "archive")]
    output: String,
    /// IANA timezone used for archive dates and the daily watch trigger.
    #[arg(long, env = "GBFS_BATCH_TIMEZONE", default_value = "America/Chicago")]
    batch_timezone: Tz,
    /// Keep SQLite observations for at least this many 24-hour days, or "forever".
    #[arg(
        long,
        env = "GBFS_RETENTION_DAYS",
        default_value = "3",
        value_name = "DAYS|forever"
    )]
    retention_days: Retention,
    /// Immediately prune verified, closed partitions (legacy shortcut for zero retention).
    #[arg(long, conflicts_with = "retention_days")]
    prune: bool,
}

impl OutputArgs {
    fn retention(&self) -> Retention {
        if self.prune {
            Retention::Days(0)
        } else {
            self.retention_days
        }
    }
}

fn parse_time(input: &str) -> Result<NaiveTime, String> {
    NaiveTime::parse_from_str(input, "%H:%M").map_err(|_| "use a 24-hour time such as 03:00".into())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut conn = db::open(&cli.db)?;
    match cli.command {
        Command::Collect(args) => {
            let source = args.resolve(&conn)?;
            let report = ingest::Collector::new()?.collect(&mut conn, &source, false)?;
            log_report(&source.system, &report);
            ensure!(
                report.failures.is_empty(),
                "{} feed error(s); successful observations were committed",
                report.failures.len()
            );
        }
        Command::Watch {
            source,
            batch_time,
            output,
        } => {
            let source = source.resolve(&conn)?;
            let collector = ingest::Collector::new()?;
            let storage = storage::open(&output.output)?;
            let system = source.system.clone();
            let schedule = Schedule {
                timezone: output.batch_timezone,
                time: batch_time,
            };
            let retention = output.retention();
            let worker = thread::Builder::new()
                .name("parquet-export".into())
                .spawn(move || {
                    publish_closed_days(&cli.db, &system, storage.as_ref(), schedule, retention)
                })?;
            let tick = Duration::from_secs(u64::from(source.min_interval_secs.min(5)));
            loop {
                ensure!(!worker.is_finished(), "background export worker stopped");
                let report = collector.collect(&mut conn, &source, true)?;
                if report.fetched != 0 || !report.failures.is_empty() {
                    log_report(&source.system, &report);
                }
                thread::sleep(tick);
            }
        }
        Command::Export {
            system,
            date,
            closed_only,
            force,
            output,
        } => {
            let storage = storage::open(&output.output)?;
            let now = Utc::now();
            let schedule = Schedule {
                timezone: output.batch_timezone,
                ..Schedule::default()
            };
            let before = (closed_only || output.prune)
                .then(|| schedule.date_at(now.timestamp_millis()))
                .transpose()?;
            publish::run(
                &mut conn,
                &cli.db,
                storage.as_ref(),
                &publish::Selection {
                    system: system.as_deref(),
                    date,
                    before,
                    schedule,
                    retention: output.retention(),
                    force,
                },
                now,
            )?;
        }
    }
    Ok(())
}

fn log_report(system: &str, report: &ingest::Report) {
    println!(
        "{} {system}: {} observations, {} skipped, {} errors",
        Utc::now().to_rfc3339(),
        report.fetched,
        report.skipped,
        report.failures.len()
    );
    for error in &report.failures {
        eprintln!("{system}: {error}");
    }
}

fn publish_closed_days(
    path: &std::path::Path,
    system: &str,
    storage: &dyn storage::Storage,
    schedule: Schedule,
    retention: Retention,
) {
    let run_batch = |now: DateTime<Utc>| -> Result<DateTime<Utc>> {
        let selection = publish::Selection {
            system: Some(system),
            before: Some(schedule.scheduled_end(now)?),
            schedule,
            retention,
            ..Default::default()
        };
        publish::run(&mut db::open(path)?, path, storage, &selection, now)?;
        schedule.next_trigger(now)
    };
    loop {
        let delay = match run_batch(Utc::now()) {
            Ok(next) => {
                println!(
                    "Next Parquet batch at {}",
                    next.with_timezone(&schedule.timezone)
                );
                (next - Utc::now()).to_std().unwrap_or_default()
            }
            Err(err) => {
                eprintln!("Export failed; retrying in 60 seconds: {err:#}");
                Duration::from_secs(60)
            }
        };
        thread::sleep(delay);
    }
}
