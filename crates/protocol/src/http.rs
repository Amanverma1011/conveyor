//! Bodies of the HTTP API that producers use.

use garde::Validate;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::limits;
use crate::state::JobState;

/// Shape checks at the HTTP boundary, so a bad field is reported by name before
/// anything else runs. `NewJob::validate` in core stays the authority; these rules
/// use the same `limits`.
#[derive(Debug, Clone, Serialize, Deserialize, Validate)]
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
    /// A job with every option left to the server's defaults.
    pub fn new(
        queue: impl Into<String>,
        kind: impl Into<String>,
        payload: serde_json::Value,
    ) -> Self {
        Self {
            queue: queue.into(),
            kind: kind.into(),
            payload,
            priority: None,
            max_attempts: None,
            timeout_secs: None,
            run_at: None,
            delay_secs: None,
            idempotency_key: None,
            group_key: None,
        }
    }
}

/// Several jobs in one request, enqueued all or none.
#[derive(Debug, Clone, Serialize, Deserialize, Validate)]
#[serde(deny_unknown_fields)]
pub struct BatchRequest {
    #[garde(length(min = 1, max = limits::MAX_BATCH), dive)]
    pub jobs: Vec<EnqueueRequest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchReply {
    /// One entry per requested job, in the same order.
    pub jobs: Vec<BatchItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchItem {
    pub id: Uuid,
    /// `true` if the idempotency key had already created this job.
    pub duplicate: bool,
}

/// A job as the API shows it.
#[derive(Debug, Clone, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobPage {
    pub jobs: Vec<JobView>,
    /// Pass as `before` to fetch the next page. Absent on the last page.
    pub next_before: Option<String>,
}

/// Body of every error reply.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorReply {
    pub error: ErrorDetail,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorDetail {
    /// Stable name to match on, e.g. `not_found`.
    pub code: String,
    /// For people; may change.
    pub message: String,
}
