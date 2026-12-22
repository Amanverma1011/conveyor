//! Request and response shapes. They are separate from the domain types so the
//! wire format can stay stable while the domain evolves, and so internal fields
//! (the lease token) can never leak by accident.

use chrono::{DateTime, Utc};
use conveyor_core::{Job, JobState, NewCronSchedule, NewJob, limits};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ApiError;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnqueueRequest {
    pub queue: String,
    pub kind: String,
    #[serde(default)]
    pub payload: serde_json::Value,
    pub priority: Option<i16>,
    pub max_attempts: Option<i32>,
    pub timeout_secs: Option<i32>,
    /// Absolute start time. Mutually exclusive with `delay_secs`.
    pub run_at: Option<DateTime<Utc>>,
    /// Relative start time. Mutually exclusive with `run_at`.
    pub delay_secs: Option<u32>,
    pub idempotency_key: Option<String>,
}

impl EnqueueRequest {
    /// `header_key` is the `Idempotency-Key` header, the usual place for it in HTTP
    /// APIs. It may also come in the body; if both are present they must agree.
    pub fn into_new_job(self, header_key: Option<String>) -> Result<NewJob, ApiError> {
        let idempotency_key = match (header_key, self.idempotency_key) {
            (Some(h), Some(b)) if h != b => {
                return Err(ApiError::bad_request(
                    "Idempotency-Key header and body idempotency_key differ",
                ));
            }
            (h, b) => h.or(b),
        };
        let run_at = match (self.run_at, self.delay_secs) {
            (Some(_), Some(_)) => {
                return Err(ApiError::bad_request("set run_at or delay_secs, not both"));
            }
            (Some(at), None) => Some(at),
            (None, Some(delay)) => Some(Utc::now() + chrono::Duration::seconds(i64::from(delay))),
            (None, None) => None,
        };
        let payload = if self.payload.is_null() {
            serde_json::json!({})
        } else {
            self.payload
        };
        let mut job = NewJob::new(self.queue, self.kind, payload)
            .priority(self.priority.unwrap_or(0))
            .max_attempts(self.max_attempts.unwrap_or(limits::DEFAULT_MAX_ATTEMPTS))
            .timeout_secs(self.timeout_secs.unwrap_or(limits::DEFAULT_TIMEOUT_SECS));
        job.run_at = run_at;
        job.idempotency_key = idempotency_key;
        Ok(job)
    }
}

/// A job as the API shows it.
#[derive(Debug, Serialize, Deserialize)]
pub struct JobView {
    pub id: Uuid,
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
    pub state: JobState,
    pub priority: i16,
    pub attempt: i32,
    pub max_attempts: i32,
    pub run_at: DateTime<Utc>,
    pub timeout_secs: i32,
    pub idempotency_key: Option<String>,
    pub locked_by: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

impl From<Job> for JobView {
    fn from(job: Job) -> Self {
        Self {
            id: job.id,
            queue: job.queue,
            kind: job.kind,
            payload: job.payload,
            state: job.state,
            priority: job.priority,
            attempt: job.attempt,
            max_attempts: job.max_attempts,
            run_at: job.run_at,
            timeout_secs: job.timeout_secs,
            idempotency_key: job.idempotency_key,
            locked_by: job.locked_by,
            lease_expires_at: job.lease_expires_at,
            last_error: job.last_error,
            created_at: job.created_at,
            started_at: job.started_at,
            finished_at: job.finished_at,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListQuery {
    pub queue: Option<String>,
    pub state: Option<JobState>,
    pub before: Option<Uuid>,
    pub limit: Option<u32>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobPage {
    pub jobs: Vec<JobView>,
    /// Pass as `before` to fetch the next page. Absent on the last page.
    pub next_before: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleRequest {
    pub queue: String,
    pub kind: String,
    #[serde(default)]
    pub payload: serde_json::Value,
    pub cron: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

fn enabled_default() -> bool {
    true
}

impl ScheduleRequest {
    pub fn into_schedule(self, name: String) -> NewCronSchedule {
        let payload = if self.payload.is_null() {
            serde_json::json!({})
        } else {
            self.payload
        };
        NewCronSchedule {
            name,
            queue: self.queue,
            kind: self.kind,
            payload,
            cron: self.cron,
            enabled: self.enabled,
        }
    }
}
