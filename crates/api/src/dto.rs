//! Request and response shapes. They are separate from the domain types so the
//! wire format can stay stable while the domain evolves, and so internal fields
//! (the lease token) can never leak by accident.

use conveyor_core::{Attempt, Job, JobState, KindLimit, NewCronSchedule, NewJob, limits};
use garde::Validate;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::error::ApiError;

/// Shape checks at the HTTP boundary, so a bad field is reported by name before
/// anything else runs. `NewJob::validate` in core stays the authority; these rules
/// use the same `limits`.
#[derive(Debug, Deserialize, Validate)]
#[serde(deny_unknown_fields)]
pub struct EnqueueRequest {
    #[garde(length(bytes, min = 1, max = limits::MAX_QUEUE_LEN))]
    pub queue: String,
    #[garde(length(bytes, min = 1, max = limits::MAX_KIND_LEN))]
    pub kind: String,
    #[serde(default)]
    #[garde(skip)]
    pub payload: serde_json::Value,
    #[garde(range(min = *limits::PRIORITY_RANGE.start(), max = *limits::PRIORITY_RANGE.end()))]
    pub priority: Option<i16>,
    #[garde(range(min = *limits::MAX_ATTEMPTS_RANGE.start(), max = *limits::MAX_ATTEMPTS_RANGE.end()))]
    pub max_attempts: Option<i32>,
    #[garde(range(min = *limits::TIMEOUT_SECS_RANGE.start(), max = *limits::TIMEOUT_SECS_RANGE.end()))]
    pub timeout_secs: Option<i32>,
    /// Absolute start time. Mutually exclusive with `delay_secs`.
    #[garde(skip)]
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub run_at: Option<OffsetDateTime>,
    /// Relative start time. Mutually exclusive with `run_at`.
    #[garde(skip)]
    pub delay_secs: Option<u32>,
    #[garde(length(bytes, min = 1, max = limits::MAX_IDEMPOTENCY_KEY_LEN))]
    pub idempotency_key: Option<String>,
    /// Tenant, campaign or event the job belongs to.
    #[garde(length(bytes, min = 1, max = limits::MAX_GROUP_KEY_LEN))]
    pub group_key: Option<String>,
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
        if self.run_at.is_some() && self.delay_secs.is_some() {
            return Err(ApiError::bad_request("set run_at or delay_secs, not both"));
        }
        let payload = if self.payload.is_null() {
            serde_json::json!({})
        } else {
            self.payload
        };
        let mut job = NewJob::new(self.queue, self.kind, payload)
            .priority(self.priority.unwrap_or(0))
            .max_attempts(self.max_attempts.unwrap_or(limits::DEFAULT_MAX_ATTEMPTS))
            .timeout_secs(self.timeout_secs.unwrap_or(limits::DEFAULT_TIMEOUT_SECS));
        job.run_at = self.run_at;
        job.delay = self
            .delay_secs
            .map(|secs| std::time::Duration::from_secs(u64::from(secs)));
        job.idempotency_key = idempotency_key;
        job.group_key = self.group_key;
        Ok(job)
    }
}

/// Several jobs in one request, enqueued all or none.
#[derive(Debug, Deserialize, Validate)]
#[serde(deny_unknown_fields)]
pub struct BatchRequest {
    #[garde(length(min = 1, max = limits::MAX_BATCH), dive)]
    pub jobs: Vec<EnqueueRequest>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BatchReply {
    /// One entry per requested job, in the same order.
    pub jobs: Vec<BatchItem>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BatchItem {
    pub id: Uuid,
    /// `true` if the idempotency key had already created this job.
    pub duplicate: bool,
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
    #[serde(with = "time::serde::rfc3339")]
    pub run_at: OffsetDateTime,
    pub timeout_secs: i32,
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub group_key: Option<String>,
    pub locked_by: Option<String>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub lease_expires_at: Option<OffsetDateTime>,
    pub last_error: Option<String>,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub started_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub finished_at: Option<OffsetDateTime>,
    /// Set while a running job is being cancelled, and kept once it is.
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub cancel_requested_at: Option<OffsetDateTime>,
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
            group_key: job.group_key,
            locked_by: job.locked_by,
            lease_expires_at: job.lease_expires_at,
            last_error: job.last_error,
            created_at: job.created_at,
            started_at: job.started_at,
            finished_at: job.finished_at,
            cancel_requested_at: job.cancel_requested_at,
        }
    }
}

/// Limits of one kind. At least one of `rate_per_sec` and `max_running` is needed.
#[derive(Debug, Deserialize, Validate)]
#[serde(deny_unknown_fields)]
pub struct LimitRequest {
    #[garde(range(min = *limits::RATE_RANGE.start(), max = *limits::RATE_RANGE.end()))]
    pub rate_per_sec: Option<f64>,
    #[garde(range(min = 1, max = limits::MAX_LIMIT))]
    pub burst: Option<i32>,
    #[garde(range(min = 1, max = limits::MAX_LIMIT))]
    pub max_running: Option<i32>,
}

impl LimitRequest {
    pub fn into_limit(self, kind: String) -> KindLimit {
        KindLimit {
            kind,
            rate_per_sec: self.rate_per_sec,
            burst: self.burst,
            max_running: self.max_running,
        }
    }
}

/// The attempts of one job, oldest first.
#[derive(Debug, Serialize, Deserialize)]
pub struct AttemptList {
    pub attempts: Vec<Attempt>,
}

#[derive(Debug, Deserialize, Validate)]
#[serde(deny_unknown_fields)]
pub struct ListQuery {
    #[garde(length(bytes, min = 1, max = limits::MAX_QUEUE_LEN))]
    pub queue: Option<String>,
    #[garde(skip)]
    pub state: Option<JobState>,
    /// Needs `queue`.
    #[garde(length(bytes, min = 1, max = limits::MAX_GROUP_KEY_LEN))]
    pub group_key: Option<String>,
    /// `next_before` from the previous page.
    #[garde(length(bytes, min = 1, max = 64))]
    pub before: Option<String>,
    /// Clamped to `1..=MAX_LIST_LIMIT`, not rejected.
    #[garde(skip)]
    pub limit: Option<u32>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobPage {
    pub jobs: Vec<JobView>,
    /// Pass as `before` to fetch the next page. Absent on the last page.
    pub next_before: Option<String>,
}

/// Longest cron expression accepted; real ones are a few dozen bytes.
const MAX_CRON_LEN: usize = 256;

#[derive(Debug, Deserialize, Validate)]
#[serde(deny_unknown_fields)]
pub struct ScheduleRequest {
    #[garde(length(bytes, min = 1, max = limits::MAX_QUEUE_LEN))]
    pub queue: String,
    #[garde(length(bytes, min = 1, max = limits::MAX_KIND_LEN))]
    pub kind: String,
    #[serde(default)]
    #[garde(skip)]
    pub payload: serde_json::Value,
    #[garde(length(bytes, min = 1, max = MAX_CRON_LEN))]
    pub cron: String,
    /// IANA name; UTC if absent.
    #[garde(length(bytes, min = 1, max = 64))]
    pub timezone: Option<String>,
    #[garde(range(min = *limits::PRIORITY_RANGE.start(), max = *limits::PRIORITY_RANGE.end()))]
    pub priority: Option<i16>,
    #[garde(range(min = *limits::MAX_ATTEMPTS_RANGE.start(), max = *limits::MAX_ATTEMPTS_RANGE.end()))]
    pub max_attempts: Option<i32>,
    #[garde(range(min = *limits::TIMEOUT_SECS_RANGE.start(), max = *limits::TIMEOUT_SECS_RANGE.end()))]
    pub timeout_secs: Option<i32>,
    #[serde(default = "enabled_default")]
    #[garde(skip)]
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
        let defaults = NewCronSchedule::new(name, self.queue, self.kind, payload, self.cron);
        NewCronSchedule {
            timezone: self.timezone.unwrap_or(defaults.timezone),
            priority: self.priority.unwrap_or(defaults.priority),
            max_attempts: self.max_attempts.unwrap_or(defaults.max_attempts),
            timeout_secs: self.timeout_secs.unwrap_or(defaults.timeout_secs),
            enabled: self.enabled,
            ..defaults
        }
    }
}
