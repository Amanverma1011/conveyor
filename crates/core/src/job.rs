use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use conveyor_protocol::{JobState, limits};

use crate::cursor::Cursor;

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
    /// Needs `queue`.
    pub kind: Option<String>,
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
