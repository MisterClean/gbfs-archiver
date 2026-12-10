//! Discover GBFS documents and stage every successful observation independently.

use std::collections::BTreeSet;
use std::fmt;
use std::io::Read;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use chrono::{DateTime, Utc};
use reqwest::blocking::{Client, Response};
use reqwest::header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, RETRY_AFTER};
use reqwest::{StatusCode, Url};
use rusqlite::Connection;
use serde_json::Value;

use crate::db::{self, Body, Endpoint, Fetch, Poll};

const MAX_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;

pub(crate) struct Source {
    pub system: String,
    pub discovery_url: Url,
    pub language: Option<String>,
    pub feeds: Vec<String>,
    pub min_interval_secs: u32,
}

#[derive(Default)]
pub(crate) struct Report {
    pub fetched: usize,
    pub skipped: usize,
    pub failures: Vec<String>,
}

pub(crate) struct Collector {
    client: Client,
}

impl Collector {
    pub fn new() -> Result<Self> {
        let client = Client::builder()
            .user_agent(concat!("gbfs-archiver/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(45))
            .build()?;
        Ok(Self { client })
    }

    /// A forced collection bypasses due times. Both modes use HTTP validators and
    /// persist observations for successful conditional requests.
    pub fn collect(
        &self,
        conn: &mut Connection,
        source: &Source,
        due_only: bool,
    ) -> Result<Report> {
        ensure!(
            source.min_interval_secs > 0,
            "minimum polling interval must be positive"
        );
        ensure!(
            !source.system.trim().is_empty(),
            "system name must not be blank"
        );
        let discovery = Endpoint {
            system: &source.system,
            feed: "gbfs",
            language: "",
            url: source.discovery_url.as_str(),
        };
        let mut report = Report::default();
        let mut cycle = Cycle {
            collector: self,
            conn,
            interval: source.min_interval_secs,
            due_only,
            report: &mut report,
        };
        let last_catalog = cycle.poll(&discovery)?;
        let Some(catalog_id) = last_catalog else {
            return Ok(report);
        };
        let (base, data) = db::cached_data(cycle.conn, catalog_id)?;
        let (language, entries) = feed_list(&data, source.language.as_deref())?;
        let mut seen = BTreeSet::new();
        let base = Url::parse(&base)?;
        for entry in entries {
            let Some(name) = entry["name"].as_str().filter(|s| !s.is_empty()) else {
                cycle
                    .report
                    .failures
                    .push("gbfs: feed entry is missing a name".into());
                continue;
            };
            if !seen.insert(name) {
                cycle
                    .report
                    .failures
                    .push(format!("gbfs: duplicate feed {name:?}"));
                continue;
            }
            if name == "gbfs"
                || (!source.feeds.is_empty() && !source.feeds.iter().any(|f| f == name))
            {
                continue;
            }
            let url = entry["url"]
                .as_str()
                .filter(|url| !url.trim().is_empty())
                .context("feed entry is missing its URL")
                .and_then(|raw| http_url(base.join(raw)?));
            match url {
                Ok(url) => {
                    cycle.poll(&Endpoint {
                        system: &source.system,
                        feed: name,
                        language,
                        url: url.as_str(),
                    })?;
                }
                Err(error) => cycle.report.failures.push(format!("{name}: {error:#}")),
            }
        }
        for name in &source.feeds {
            if name != "gbfs" && !seen.contains(name.as_str()) {
                cycle
                    .report
                    .failures
                    .push(format!("{name}: feed is absent from discovery"));
            }
        }
        Ok(report)
    }

    fn get(&self, endpoint: &Endpoint<'_>, poll: &Poll) -> Result<Reply> {
        let mut req = self.client.get(endpoint.url);
        if let Some(etag) = &poll.etag {
            req = req.header(IF_NONE_MATCH, etag);
        }
        if let Some(modified) = &poll.modified {
            req = req.header(IF_MODIFIED_SINCE, modified);
        }
        let response = req
            .send()
            .map_err(reqwest::Error::without_url)
            .context("request failed")?;
        if let Err(status) = response.error_for_status_ref() {
            let error = anyhow::Error::new(status.without_url());
            return Err(match retry_after(&response) {
                Some(retry) => error.context(retry),
                None => error,
            });
        }
        let reply = Reply::read(response, poll)?;
        // Keep using the last valid catalog if the publisher returns a malformed replacement.
        if endpoint.feed == "gbfs"
            && let Content::Document { data, .. } = &reply.content
        {
            feed_list(data, None)?;
        }
        Ok(reply)
    }
}

struct Cycle<'a> {
    collector: &'a Collector,
    conn: &'a mut Connection,
    interval: u32,
    due_only: bool,
    report: &'a mut Report,
}

impl Cycle<'_> {
    /// Persistence failures stop the cycle. A publisher failure leaves the last
    /// successful observation available for discovery and conditional requests.
    fn poll(&mut self, endpoint: &Endpoint<'_>) -> Result<Option<i64>> {
        let poll = endpoint.poll(self.conn)?;
        if self.due_only && !poll.due(Utc::now().timestamp_millis(), self.interval) {
            self.report.skipped += 1;
            return Ok(poll.last_id);
        }
        let result = self.collector.get(endpoint, &poll);
        let now = Utc::now().timestamp_millis();
        match result {
            Ok(reply) => {
                let body = match &reply.content {
                    Content::Document { data, envelope } => Body::Document { data, envelope },
                    Content::Unmodified(id) => Body::Unmodified(*id),
                };
                let id = endpoint
                    .record(
                        self.conn,
                        Fetch {
                            body,
                            observed_at_ms: now,
                            url: reply.url.as_str(),
                            status: reply.status,
                            etag: reply.etag.as_deref(),
                            modified: reply.modified.as_deref(),
                        },
                    )
                    .with_context(|| format!("staging feed {:?}", endpoint.feed))?;
                self.report.fetched += 1;
                Ok(Some(id))
            }
            Err(error) => {
                let retry = error.downcast_ref::<RetryAfter>().map(|r| r.0);
                endpoint.failure(self.conn, &poll, now, self.interval, retry)?;
                self.report
                    .failures
                    .push(format!("{}: {error:#}", endpoint.feed));
                Ok(poll.last_id)
            }
        }
    }
}

struct Reply {
    url: Url,
    status: u16,
    etag: Option<String>,
    modified: Option<String>,
    content: Content,
}

enum Content {
    Document { data: Value, envelope: Value },
    Unmodified(i64),
}

impl Reply {
    fn read(response: Response, poll: &Poll) -> Result<Self> {
        let url = response.url().clone();
        let status = response.status();
        let header = |name| {
            response
                .headers()
                .get(name)
                .and_then(|h| h.to_str().ok())
                .map(str::to_owned)
        };
        let mut etag = header(ETAG);
        let mut modified = header(LAST_MODIFIED);
        let content = if status == StatusCode::NOT_MODIFIED {
            ensure!(
                poll.etag.is_some() || poll.modified.is_some(),
                "unexpected unconditional HTTP 304"
            );
            etag = etag.or_else(|| poll.etag.clone());
            modified = modified.or_else(|| poll.modified.clone());
            Content::Unmodified(
                poll.last_id
                    .context("HTTP 304 without an archived response")?,
            )
        } else {
            ensure!(status == StatusCode::OK, "unexpected HTTP status {status}");
            ensure!(
                response
                    .content_length()
                    .is_none_or(|n| n <= MAX_RESPONSE_BYTES),
                "response exceeds 64 MiB"
            );
            let mut bytes = Vec::new();
            response
                .take(MAX_RESPONSE_BYTES + 1)
                .read_to_end(&mut bytes)
                .context("reading response")?;
            ensure!(
                bytes.len() as u64 <= MAX_RESPONSE_BYTES,
                "response exceeds 64 MiB"
            );
            let mut envelope: Value =
                serde_json::from_slice(&bytes).context("invalid GBFS JSON")?;
            envelope.sort_all_objects();
            let data = envelope
                .as_object_mut()
                .and_then(|o| o.remove("data"))
                .context("GBFS document is missing data")?;
            ensure!(data.is_object(), "GBFS data must be an object");
            Content::Document { data, envelope }
        };
        Ok(Self {
            url,
            status: status.as_u16(),
            etag,
            modified,
            content,
        })
    }
}

#[derive(Debug)]
struct RetryAfter(i64);

impl fmt::Display for RetryAfter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "server requested retry at UTC epoch millisecond {}",
            self.0
        )
    }
}

fn retry_after(response: &Response) -> Option<RetryAfter> {
    let raw = response.headers().get(RETRY_AFTER)?.to_str().ok()?;
    let at = if let Ok(seconds) = raw.parse::<u64>() {
        Utc::now().timestamp_millis().saturating_add(
            i64::try_from(seconds)
                .unwrap_or(i64::MAX)
                .saturating_mul(1000),
        )
    } else {
        DateTime::parse_from_rfc2822(raw).ok()?.timestamp_millis()
    };
    Some(RetryAfter(at))
}

pub(crate) fn http_url(url: Url) -> Result<Url> {
    ensure!(
        matches!(url.scheme(), "http" | "https"),
        "GBFS feed URL must use HTTP or HTTPS"
    );
    Ok(url)
}

fn feed_list<'a>(data: &'a Value, preferred: Option<&str>) -> Result<(&'a str, &'a [Value])> {
    if let Some(list) = data.get("feeds").and_then(Value::as_array) {
        return Ok(("", list));
    }
    let groups = data.as_object().context("invalid discovery data")?;
    let find = |lang: &str| {
        let (key, group) = groups.get_key_value(lang)?;
        Some((key.as_str(), group.get("feeds")?.as_array()?.as_slice()))
    };
    if let Some(lang) = preferred {
        return find(lang).ok_or_else(|| anyhow!("discovery does not advertise language {lang:?}"));
    }
    find("en")
        .or_else(|| groups.keys().find_map(|key| find(key)))
        .context("discovery is missing its feeds list")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn discovers_both_localized_and_flat_feed_lists() -> Result<()> {
        let list = json!([{"name": "station_status", "url": "station_status.json"}]);
        let localized = json!({"fr": {"feeds": list}, "en": {"feeds": list}});
        assert_eq!(feed_list(&localized, None)?.0, "en");
        assert_eq!(feed_list(&localized, Some("fr"))?.0, "fr");
        assert!(feed_list(&localized, Some("de")).is_err());
        let flat = json!({"feeds": list});
        assert_eq!(
            feed_list(&flat, Some("fr"))?,
            ("", list.as_array().unwrap().as_slice())
        );
        assert!(feed_list(&json!({"error": "temporarily unavailable"}), None).is_err());
        Ok(())
    }

    #[test]
    fn producer_timestamps_accept_both_gbfs_conventions() {
        assert_eq!(db::gbfs_time_ms(&json!(1)), Some(1000));
        assert_eq!(
            db::gbfs_time_ms(&json!("1970-01-01T01:00:01.123+01:00")),
            Some(1123)
        );
        assert_eq!(db::gbfs_time_ms(&json!("bad time")), None);
    }
}
