use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::{CoreError, Result};
use crate::job::{NewJob, validate_queue_name};

/// A recurring job definition. Every replica's maintenance loop looks for due
/// schedules; the store makes sure each tick produces exactly one job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CronSchedule {
    pub name: String,
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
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
        let expr = normalize_cron_expr(&self.cron)?;
        next_fire_after(&expr, Utc::now())?;
        Ok(expr)
    }
}

/// Accepts standard 5-field cron (`min hour dom month dow`) and the 6-field form with
/// seconds. Returns the 6-field form the `cron` crate expects.
pub fn normalize_cron_expr(expr: &str) -> Result<String> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    let normalized = match fields.len() {
        5 => format!("0 {}", fields.join(" ")),
        6 => fields.join(" "),
        n => {
            return Err(CoreError::validation(format!(
                "cron expression must have 5 or 6 fields, got {n}"
            )));
        }
    };
    cron::Schedule::from_str(&normalized)
        .map_err(|e| CoreError::validation(format!("invalid cron expression `{expr}`: {e}")))?;
    Ok(normalized)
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
    use chrono::TimeZone;

    #[test]
    fn five_field_expressions_get_a_seconds_field() {
        assert_eq!(normalize_cron_expr("*/5 * * * *").unwrap(), "0 */5 * * * *");
        assert_eq!(
            normalize_cron_expr("30 */5 * * * *").unwrap(),
            "30 */5 * * * *"
        );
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
                cron: "nope".into(),
                ..good
            }
            .validate()
            .is_err()
        );
    }
}
