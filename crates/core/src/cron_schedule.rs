use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::cron_dow::translate_day_of_week;
use crate::cron_eval::CronExpr;
use crate::cron_zone;
use crate::error::{CoreError, Result};
use crate::new_job::{NewJob, validate_queue_name};
use conveyor_protocol::limits;

/// A recurring job definition. Every replica's maintenance loop looks for due
/// schedules; the store makes sure each tick produces exactly one job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CronSchedule {
    pub name: String,
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
    /// The expression as the client wrote it (standard cron numbering).
    pub cron: String,
    /// IANA timezone the expression is evaluated in.
    pub timezone: String,
    pub priority: i16,
    pub max_attempts: i32,
    pub timeout_secs: i32,
    /// Each tick waits a random time up to this many seconds, so that schedules for the
    /// same minute do not all start at once.
    #[serde(default)]
    pub jitter_secs: i16,
    pub enabled: bool,
    #[serde(with = "time::serde::rfc3339")]
    pub next_run_at: OffsetDateTime,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub last_enqueued_at: Option<OffsetDateTime>,
}

/// Create or replace a schedule.
#[derive(Debug, Clone, PartialEq)]
pub struct NewCronSchedule {
    pub name: String,
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
    pub cron: String,
    pub timezone: String,
    pub priority: i16,
    pub max_attempts: i32,
    pub timeout_secs: i32,
    /// Longest random delay of a tick, 0 to 10 seconds.
    pub jitter_secs: i16,
    pub enabled: bool,
}

impl NewCronSchedule {
    /// An enabled schedule in UTC with the default job options.
    pub fn new(
        name: impl Into<String>,
        queue: impl Into<String>,
        kind: impl Into<String>,
        payload: serde_json::Value,
        cron: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            queue: queue.into(),
            kind: kind.into(),
            payload,
            cron: cron.into(),
            timezone: "UTC".to_owned(),
            priority: 0,
            max_attempts: limits::DEFAULT_MAX_ATTEMPTS,
            timeout_secs: limits::DEFAULT_TIMEOUT_SECS,
            jitter_secs: 0,
            enabled: true,
        }
    }

    /// The job each tick enqueues.
    pub fn job(&self) -> NewJob {
        NewJob::new(&self.queue, &self.kind, self.payload.clone())
            .priority(self.priority)
            .max_attempts(self.max_attempts)
            .timeout_secs(self.timeout_secs)
    }

    /// Validates the schedule and returns the normalized cron expression.
    pub fn validate(&self) -> Result<String> {
        if self.name.is_empty()
            || self.name.len() > 128
            || !self
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return Err(CoreError::validation(
                "schedule name must be 1..=128 chars of [A-Za-z0-9_.-]",
            ));
        }
        validate_queue_name(&self.queue)?;
        self.job().validate()?;
        cron_zone::find(&self.timezone)?;
        if !limits::JITTER_SECS_RANGE.contains(&self.jitter_secs) {
            return Err(CoreError::validation(format!(
                "jitter_secs must be in {:?}",
                limits::JITTER_SECS_RANGE
            )));
        }
        if self.cron.contains('\0') {
            return Err(CoreError::validation(
                "cron must not contain NUL characters",
            ));
        }
        normalize_cron_expr(&self.cron)
    }
}

/// Accepts standard 5-field cron (`min hour dom month dow`) and a 6-field form that
/// puts a seconds field in front (`sec min hour dom month dow`). In both, days of
/// the week follow standard cron: 0-6 with Sunday = 0, 7 also Sunday, or names.
///
/// Returns the 6-field form the store keeps, with the day-of-week field rewritten to
/// count from Sunday = 1. Earlier releases read stored expressions in that numbering,
/// so it stays the same while old and new releases run together. When both
/// day-of-month and day-of-week are restricted, a time must match both, not either
/// one as in Vixie cron.
pub fn normalize_cron_expr(expr: &str) -> Result<String> {
    let mut fields: Vec<&str> = expr.split_whitespace().collect();
    match fields.len() {
        5 => fields.insert(0, "0"),
        6 => {}
        n => {
            return Err(CoreError::validation(format!(
                "cron expression must have 5 or 6 fields, got {n}"
            )));
        }
    }
    let day_of_week = translate_day_of_week(fields[5])?;
    fields[5] = &day_of_week;
    let normalized = fields.join(" ");
    normalized.parse::<CronExpr>()?;
    Ok(normalized)
}

/// Whether two normalized expressions describe the same set of times, however they
/// are written (`MON-FRI` and `2,3,4,5,6`).
pub fn same_fire_times(a: &str, b: &str) -> Result<bool> {
    Ok(a.parse::<CronExpr>()? == b.parse::<CronExpr>()?)
}

/// Next fire time strictly after `after`, evaluating the expression in `timezone`
/// (an IANA name). `cron_zone` describes what happens around daylight saving changes.
pub fn next_fire_after(
    normalized_expr: &str,
    timezone: &str,
    after: OffsetDateTime,
) -> Result<OffsetDateTime> {
    let expr: CronExpr = normalized_expr.parse()?;
    cron_zone::next_after(&expr, &cron_zone::find(timezone)?, after)
        .ok_or_else(|| CoreError::validation("cron expression never fires"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::{Weekday, macros::datetime};

    #[test]
    fn five_field_expressions_get_a_seconds_field() {
        assert_eq!(normalize_cron_expr("*/5 * * * *").unwrap(), "0 */5 * * * *");
        assert_eq!(
            normalize_cron_expr("30 */5 * * * *").unwrap(),
            "30 */5 * * * *"
        );
    }

    #[test]
    fn day_of_week_uses_standard_numbering() {
        assert_eq!(
            normalize_cron_expr("0 9 * * 1-5").unwrap(),
            "0 0 9 * * 2,3,4,5,6"
        );
        assert_eq!(normalize_cron_expr("0 9 * * 0").unwrap(), "0 0 9 * * 1");
        assert_eq!(normalize_cron_expr("0 9 * * 7").unwrap(), "0 0 9 * * 1");
    }

    #[test]
    fn weekdays_from_a_friday_skip_the_weekend() {
        // 2026-12-25 is a Friday.
        let expr = normalize_cron_expr("0 9 * * 1-5").unwrap();
        let mut at = datetime!(2026-12-25 10:00 UTC);
        let mut fired = Vec::new();
        for _ in 0..5 {
            at = next_fire_after(&expr, "UTC", at).unwrap();
            fired.push(at.weekday());
        }
        assert_eq!(
            fired,
            [
                Weekday::Monday,
                Weekday::Tuesday,
                Weekday::Wednesday,
                Weekday::Thursday,
                Weekday::Friday
            ]
        );
    }

    #[test]
    fn sunday_and_names_fire_on_the_right_day() {
        let friday = datetime!(2026-12-25 10:00 UTC);
        for expr in ["0 9 * * 0", "0 9 * * 7", "0 9 * * sun"] {
            let next = next_fire_after(&normalize_cron_expr(expr).unwrap(), "UTC", friday).unwrap();
            assert_eq!(next, datetime!(2026-12-27 9:00 UTC), "{expr}");
        }
        let sat = normalize_cron_expr("30 0 9 * * SAT").unwrap();
        let next = next_fire_after(&sat, "UTC", friday).unwrap();
        assert_eq!(next, datetime!(2026-12-26 9:00:30 UTC));
    }

    #[test]
    fn rejects_garbage() {
        assert!(normalize_cron_expr("every five minutes").is_err());
        assert!(normalize_cron_expr("99 * * * *").is_err());
    }

    #[test]
    fn next_fire_is_strictly_after() {
        let expr = normalize_cron_expr("*/15 * * * *").unwrap();
        let at = datetime!(2026-01-01 10:15 UTC);
        let next = next_fire_after(&expr, "UTC", at).unwrap();
        assert_eq!(next, datetime!(2026-01-01 10:30 UTC));
    }

    #[test]
    fn schedule_validation_checks_every_part() {
        let good = NewCronSchedule::new(
            "nightly-report",
            "reports",
            "report.build",
            serde_json::json!({}),
            "0 2 * * *",
        );
        assert!(good.validate().is_ok());
        assert!(
            NewCronSchedule {
                name: "bad name".into(),
                ..good.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            NewCronSchedule {
                queue: "BAD".into(),
                ..good.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            NewCronSchedule {
                payload: serde_json::json!({"a": "\u{0}"}),
                ..good.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            NewCronSchedule {
                timezone: "Mars/Olympus".into(),
                ..good.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            NewCronSchedule {
                cron: "nope".into(),
                ..good
            }
            .validate()
            .is_err()
        );
    }
}
