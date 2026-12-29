use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::cursor::Cursor;
use crate::error::{CoreError, Result};

/// Input bounds. They live in one place so the API, the docs and the tests agree.
pub mod limits {
    pub const MAX_QUEUE_LEN: usize = 64;
    pub const MAX_KIND_LEN: usize = 128;
    pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 255;
    pub const MAX_GROUP_KEY_LEN: usize = 128;
    pub const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
    pub const PRIORITY_RANGE: std::ops::RangeInclusive<i16> = -100..=100;
    pub const MAX_ATTEMPTS_RANGE: std::ops::RangeInclusive<i32> = 1..=100;
    pub const TIMEOUT_SECS_RANGE: std::ops::RangeInclusive<i32> = 1..=86_400;
    pub const DEFAULT_MAX_ATTEMPTS: i32 = 5;
    pub const DEFAULT_TIMEOUT_SECS: i32 = 300;
    /// Most jobs in one batch enqueue.
    pub const MAX_BATCH: usize = 500;
    /// Range of a kind's `rate_per_sec`.
    pub const RATE_RANGE: std::ops::RangeInclusive<f64> = 0.001..=100_000.0;
    /// Largest `burst` and `max_running` of a kind.
    pub const MAX_LIMIT: i32 = 1_000_000;
    pub const MAX_LIST_LIMIT: u32 = 500;
    pub const MAX_KEY_NAME_LEN: usize = 64;
    /// Most queues one API key can be limited to.
    pub const MAX_KEY_QUEUES: usize = 100;
    /// Range of an API key's requests per second.
    pub const KEY_RATE_RANGE: std::ops::RangeInclusive<i32> = 1..=100_000;
    /// Longest relative start delay, the range of the API's `delay_secs`.
    pub const MAX_DELAY_SECS: u64 = u32::MAX as u64;
}

/// Lifecycle of a job.
///
/// ```text
///   enqueue ──► available ──claim──► running ──ok──► succeeded
///                 ▲   │                 │
///                 │   └─cancel─► cancelled
///                 │                     │ error / lease expired
///                 │                     ├─cancel requested─► cancelled
///                 └──── retry (backoff) ┤
///                                       └─ attempts exhausted / permanent ──► dead
///   dead ──requeue──► available
/// ```
///
/// A job scheduled for later is `available` with `run_at` in the future; there is no
/// separate state, so the claim query has a single predicate to index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Available,
    Running,
    Succeeded,
    Dead,
    Cancelled,
}

impl JobState {
    pub const ALL: [JobState; 5] = [
        JobState::Available,
        JobState::Running,
        JobState::Succeeded,
        JobState::Dead,
        JobState::Cancelled,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            JobState::Available => "available",
            JobState::Running => "running",
            JobState::Succeeded => "succeeded",
            JobState::Dead => "dead",
            JobState::Cancelled => "cancelled",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            JobState::Succeeded | JobState::Dead | JobState::Cancelled
        )
    }
}

impl std::str::FromStr for JobState {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self> {
        JobState::ALL
            .into_iter()
            .find(|state| state.as_str() == s)
            .ok_or_else(|| CoreError::validation(format!("unknown job state `{s}`")))
    }
}

impl std::fmt::Display for JobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A job as stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub id: Uuid,
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
    pub state: JobState,
    pub priority: i16,
    /// Number of times the job has been claimed. Incremented on claim, so a running
    /// job's `attempt` is the attempt in progress.
    pub attempt: i32,
    pub max_attempts: i32,
    #[serde(with = "time::serde::rfc3339")]
    pub run_at: OffsetDateTime,
    pub timeout_secs: i32,
    pub idempotency_key: Option<String>,
    /// Tenant, campaign or event the job belongs to.
    #[serde(default)]
    pub group_key: Option<String>,
    pub lease_token: Option<Uuid>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub lease_expires_at: Option<OffsetDateTime>,
    pub locked_by: Option<String>,
    pub last_error: Option<String>,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub started_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub finished_at: Option<OffsetDateTime>,
    /// Set when an operator cancelled the job while it was running.
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub cancel_requested_at: Option<OffsetDateTime>,
}

impl Job {
    /// The fencing token for the current attempt. `None` unless the job is running.
    pub fn lease(&self) -> Option<Lease> {
        match (self.state, self.lease_token) {
            (JobState::Running, Some(token)) => Some(Lease {
                job_id: self.id,
                token,
            }),
            _ => None,
        }
    }

    pub fn timeout(&self) -> std::time::Duration {
        // timeout_secs is validated to 1..=86400 and checked by the schema, so the
        // absolute value is the value
        std::time::Duration::from_secs(u64::from(self.timeout_secs.unsigned_abs()))
    }
}

/// Proof that a worker owns one attempt of a job. Every write a worker makes is
/// conditional on this token, so a worker whose lease expired cannot overwrite the
/// result of the worker that took the job over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lease {
    pub job_id: Uuid,
    pub token: Uuid,
}

/// What a successful heartbeat tells the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Heartbeat {
    /// The lease was renewed; keep going.
    Renewed,
    /// The lease was renewed, but an operator wants the job cancelled: stop the
    /// handler and call [`crate::JobStore::finish_cancelled`].
    CancelRequested,
}

/// Result of an enqueue. A repeated idempotency key returns the original job
/// instead of creating a second one.
#[derive(Debug, Clone, PartialEq)]
pub enum EnqueueOutcome {
    Created(Job),
    Duplicate(Job),
}

impl EnqueueOutcome {
    pub fn job(&self) -> &Job {
        match self {
            EnqueueOutcome::Created(job) | EnqueueOutcome::Duplicate(job) => job,
        }
    }

    pub fn into_job(self) -> Job {
        match self {
            EnqueueOutcome::Created(job) | EnqueueOutcome::Duplicate(job) => job,
        }
    }

    pub fn is_duplicate(&self) -> bool {
        matches!(self, EnqueueOutcome::Duplicate(_))
    }
}

/// Filter for listing jobs, newest first, with keyset pagination: pass the last job
/// you saw as `before` to get the next page.
#[derive(Debug, Clone, Default)]
pub struct ListFilter {
    pub queue: Option<String>,
    pub state: Option<JobState>,
    /// Needs `queue`: a group belongs to one queue.
    pub group_key: Option<String>,
    pub before: Option<Cursor>,
    pub limit: u32,
}

impl ListFilter {
    pub fn effective_limit(&self) -> u32 {
        self.limit.clamp(1, limits::MAX_LIST_LIMIT)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_round_trips_through_strings() {
        for state in JobState::ALL {
            assert_eq!(state.as_str().parse::<JobState>().unwrap(), state);
        }
        assert!("paused".parse::<JobState>().is_err());
    }

    #[test]
    fn list_limit_is_clamped() {
        assert_eq!(
            ListFilter {
                limit: 0,
                ..Default::default()
            }
            .effective_limit(),
            1
        );
        assert_eq!(
            ListFilter {
                limit: 10_000,
                ..Default::default()
            }
            .effective_limit(),
            500
        );
    }
}
