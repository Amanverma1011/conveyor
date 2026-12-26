use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::cron_dow::translate_day_of_week;
use crate::error::{CoreError, Result};
use crate::new_job::{NewJob, validate_queue_name};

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
    pub enabled: bool,
    pub next_run_at: DateTime<Utc>,
    pub last_enqueued_at: Option<DateTime<Utc>>,
}

/// Create or replace a schedule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewCronSchedule {
    pub name: String,
    pub queue: String,
    pub kind: String,
    #[serde(default)]
    pub payload: serde_json::Value,
    pub cron: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

impl NewCronSchedule {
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
        NewJob::new(&self.queue, &self.kind, self.payload.clone()).validate()?;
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
/// Returns the 6-field form the `cron` crate evaluates, with the day-of-week field
/// rewritten into its numbering (Sunday = 1). When both day-of-month and
/// day-of-week are restricted, a time must match both (the `cron` crate's rule),
/// not either one as in Vixie cron.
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
    cron::Schedule::from_str(&normalized)
        .map_err(|e| CoreError::validation(format!("invalid cron expression `{expr}`: {e}")))?;
    Ok(normalized)
}

/// Whether two normalized expressions describe the same set of times, however they
/// are written (`MON-FRI` and `2,3,4,5,6`).
pub fn same_fire_times(a: &str, b: &str) -> Result<bool> {
    let parse = |expr: &str| {
        cron::Schedule::from_str(expr)
            .map_err(|e| CoreError::validation(format!("invalid cron expression `{expr}`: {e}")))
    };
    Ok(parse(a)?.timeunitspec_eq(&parse(b)?))
}

/// Next fire time strictly after `after`.
pub fn next_fire_after(normalized_expr: &str, after: DateTime<Utc>) -> Result<DateTime<Utc>> {
    let schedule = cron::Schedule::from_str(normalized_expr)
        .map_err(|e| CoreError::validation(format!("invalid cron expression: {e}")))?;
    schedule
        .after(&after)
        .next()
        .ok_or_else(|| CoreError::validation("cron expression never fires"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Datelike, TimeZone, Weekday};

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
        let mut at = Utc.with_ymd_and_hms(2026, 12, 25, 10, 0, 0).unwrap();
        let mut fired = Vec::new();
        for _ in 0..5 {
            at = next_fire_after(&expr, at).unwrap();
            fired.push(at.weekday());
        }
        assert_eq!(
            fired,
            [
                Weekday::Mon,
                Weekday::Tue,
                Weekday::Wed,
                Weekday::Thu,
                Weekday::Fri
            ]
        );
    }

    #[test]
    fn sunday_and_names_fire_on_the_right_day() {
        let friday = Utc.with_ymd_and_hms(2026, 12, 25, 10, 0, 0).unwrap();
        for expr in ["0 9 * * 0", "0 9 * * 7", "0 9 * * sun"] {
            let next = next_fire_after(&normalize_cron_expr(expr).unwrap(), friday).unwrap();
            assert_eq!(
                next,
                Utc.with_ymd_and_hms(2026, 12, 27, 9, 0, 0).unwrap(),
                "{expr}"
            );
        }
        let sat = normalize_cron_expr("30 0 9 * * SAT").unwrap();
        let next = next_fire_after(&sat, friday).unwrap();
        assert_eq!(next, Utc.with_ymd_and_hms(2026, 12, 26, 9, 0, 30).unwrap());
    }

    #[test]
    fn rejects_garbage() {
        assert!(normalize_cron_expr("every five minutes").is_err());
        assert!(normalize_cron_expr("99 * * * *").is_err());
    }

    #[test]
    fn next_fire_is_strictly_after() {
        let expr = normalize_cron_expr("*/15 * * * *").unwrap();
        let at = Utc.with_ymd_and_hms(2026, 1, 1, 10, 15, 0).unwrap();
        let next = next_fire_after(&expr, at).unwrap();
        assert_eq!(next, Utc.with_ymd_and_hms(2026, 1, 1, 10, 30, 0).unwrap());
    }

    #[test]
    fn schedule_validation_checks_every_part() {
        let good = NewCronSchedule {
            name: "nightly-report".into(),
            queue: "reports".into(),
            kind: "report.build".into(),
            payload: serde_json::json!({}),
            cron: "0 2 * * *".into(),
            enabled: true,
        };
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
                cron: "nope".into(),
                ..good
            }
            .validate()
            .is_err()
        );
    }
}
