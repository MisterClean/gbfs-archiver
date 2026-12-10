//! Local calendar partitions and the daily publication trigger share one IANA time zone.

use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone, Utc};
use chrono_tz::{GapInfo, Tz};

#[derive(Clone, Copy, Debug)]
pub(crate) struct Schedule {
    pub timezone: Tz,
    pub time: NaiveTime,
}

impl Default for Schedule {
    fn default() -> Self {
        Self {
            timezone: chrono_tz::America::Chicago,
            time: NaiveTime::from_hms_opt(3, 0, 0).expect("03:00 is a valid wall time"),
        }
    }
}

impl Schedule {
    /// Choose the first occurrence of a repeated time, or the first instant after a gap.
    fn resolve(&self, local: NaiveDateTime) -> Result<DateTime<Utc>> {
        self.timezone
            .from_local_datetime(&local)
            .earliest()
            .or_else(|| GapInfo::new(&local, &self.timezone)?.end)
            .map(|instant| instant.to_utc())
            .with_context(|| format!("cannot resolve {local} in {}", self.timezone))
    }

    /// Half-open UTC millisecond range between consecutive local midnights.
    /// A skipped calendar date has an empty range.
    pub fn bounds(&self, day: NaiveDate) -> Result<(i64, i64)> {
        let next = day.succ_opt().context("partition date has no successor")?;
        let start = self.resolve(day.and_time(NaiveTime::MIN))?;
        let end = self.resolve(next.and_time(NaiveTime::MIN))?;
        Ok((start.timestamp_millis(), end.timestamp_millis()))
    }

    pub fn date_at(&self, ms: i64) -> Result<NaiveDate> {
        let instant =
            DateTime::from_timestamp_millis(ms).context("invalid observation timestamp")?;
        let utc = instant.naive_utc();
        let offset = self.timezone.offset_from_utc_datetime(&utc).fix();
        let date = utc
            .checked_add_offset(offset)
            .context("observation is outside the local calendar range")?
            .date();
        let next = date.succ_opt().context("partition date has no successor")?;
        // A handful of IANA transitions moved clocks back across midnight. Once the
        // first midnight has passed, keep the observation in the partition it opened.
        if instant >= self.resolve(next.and_time(NaiveTime::MIN))? {
            Ok(next)
        } else {
            Ok(date)
        }
    }

    /// Exclusive date cutoff as of the most recent scheduled trigger, including on restart.
    pub fn scheduled_end(&self, now: DateTime<Utc>) -> Result<NaiveDate> {
        let day = self.date_at(now.timestamp_millis())?;
        if now >= self.resolve(day.and_time(self.time))? {
            Ok(day)
        } else {
            day.pred_opt().context("trigger date has no predecessor")
        }
    }

    /// First trigger strictly after the supplied instant.
    pub fn next_trigger(&self, now: DateTime<Utc>) -> Result<DateTime<Utc>> {
        let last = self.scheduled_end(now)?;
        let next = last.succ_opt().context("trigger date has no successor")?;
        self.resolve(next.and_time(self.time))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn day(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    #[test]
    fn daily_trigger_follows_chicago_summer_and_winter_time() -> Result<()> {
        let schedule = Schedule::default();
        for (before, at, prior, today) in [
            (
                "2026-07-02T07:59:59Z",
                "2026-07-02T08:00:00Z",
                "2026-07-01",
                "2026-07-02",
            ),
            (
                "2026-12-02T08:59:59Z",
                "2026-12-02T09:00:00Z",
                "2026-12-01",
                "2026-12-02",
            ),
        ] {
            assert_eq!(schedule.next_trigger(utc(before))?, utc(at));
            assert_eq!(schedule.scheduled_end(utc(before))?, day(prior));
            assert_eq!(schedule.scheduled_end(utc(at))?, day(today));
        }
        Ok(())
    }

    #[test]
    fn chicago_calendar_days_include_both_fall_hours_and_skip_the_spring_gap() -> Result<()> {
        let schedule = Schedule::default();
        for (date, start, end, hours) in [
            (
                "2026-03-08",
                "2026-03-08T06:00:00Z",
                "2026-03-09T05:00:00Z",
                23,
            ),
            (
                "2026-11-01",
                "2026-11-01T05:00:00Z",
                "2026-11-02T06:00:00Z",
                25,
            ),
        ] {
            let date = day(date);
            let range = schedule.bounds(date)?;
            assert_eq!(
                range,
                (utc(start).timestamp_millis(), utc(end).timestamp_millis())
            );
            assert_eq!(range.1 - range.0, hours * 3_600_000);
            assert_eq!(schedule.date_at(range.0)?, date);
            assert_eq!(schedule.date_at(range.1 - 1)?, date);
            assert_eq!(schedule.date_at(range.1)?, date.succ_opt().unwrap());
        }
        Ok(())
    }

    #[test]
    fn a_missing_trigger_runs_at_gap_end_and_a_repeated_trigger_runs_once() -> Result<()> {
        let mut schedule = Schedule {
            time: NaiveTime::from_hms_opt(2, 30, 0).unwrap(),
            ..Schedule::default()
        };
        assert_eq!(
            schedule.next_trigger(utc("2026-03-08T07:59:00Z"))?,
            utc("2026-03-08T08:00:00Z")
        );
        assert_eq!(
            schedule.next_trigger(utc("2026-03-08T08:00:00Z"))?,
            utc("2026-03-09T07:30:00Z")
        );
        schedule.time = NaiveTime::from_hms_opt(1, 30, 0).unwrap();
        assert_eq!(
            schedule.next_trigger(utc("2026-11-01T06:29:00Z"))?,
            utc("2026-11-01T06:30:00Z")
        );
        assert_eq!(
            schedule.next_trigger(utc("2026-11-01T07:15:00Z"))?,
            utc("2026-11-02T07:30:00Z")
        );
        Ok(())
    }

    #[test]
    fn skipped_date_has_empty_range_and_an_adjacent_day_starts_at_the_same_instant() -> Result<()> {
        let schedule = Schedule {
            timezone: chrono_tz::Pacific::Apia,
            ..Schedule::default()
        };
        let skipped = schedule.bounds(day("2011-12-30"))?;
        assert_eq!(skipped.0, skipped.1);
        assert_eq!(schedule.bounds(day("2011-12-29"))?.1, skipped.0);
        assert_eq!(schedule.date_at(skipped.1)?, day("2011-12-31"));
        Ok(())
    }

    #[test]
    fn moving_clocks_back_across_midnight_keeps_the_new_partition_open() -> Result<()> {
        let schedule = Schedule {
            timezone: chrono_tz::America::St_Johns,
            time: NaiveTime::MIN,
        };
        let midnight = utc("2009-11-01T02:30:00Z");
        let repeated_hour = utc("2009-11-01T02:40:00Z");
        assert_eq!(
            schedule.bounds(day("2009-11-01"))?.0,
            midnight.timestamp_millis()
        );
        assert_eq!(
            schedule.date_at(repeated_hour.timestamp_millis())?,
            day("2009-11-01")
        );
        assert_eq!(
            schedule.next_trigger(repeated_hour)?,
            utc("2009-11-02T03:30:00Z")
        );
        Ok(())
    }
}
