//! The history of a job: one entry per attempt.

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::error::{CoreError, Result};
use conveyor_protocol::JobState;

use crate::job::Job;

/// How an attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptOutcome {
    Succeeded,
    /// The handler returned an error, panicked or ran past its timeout.
    Failed,
    /// The lease ran out: the worker crashed, was killed or lost the database.
    Expired,
    Cancelled,
}

impl AttemptOutcome {
    pub const ALL: [Self; 4] = [
        Self::Succeeded,
        Self::Failed,
        Self::Expired,
        Self::Cancelled,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Expired => "expired",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::str::FromStr for AttemptOutcome {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|outcome| outcome.as_str() == s)
            .ok_or_else(|| CoreError::validation(format!("unknown attempt outcome `{s}`")))
    }
}

/// One attempt at a job. `finished_at` and `outcome` are absent while it runs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Attempt {
    /// Starts again at 1 when a dead job is requeued.
    pub attempt: i32,
    pub worker: Option<String>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub started_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub finished_at: Option<OffsetDateTime>,
    pub outcome: Option<AttemptOutcome>,
    pub error: Option<String>,
}

impl Attempt {
    /// The attempt in progress, if `job` is running.
    pub fn in_progress(job: &Job) -> Option<Self> {
        (job.state == JobState::Running).then(|| Self {
            attempt: job.attempt,
            worker: job.locked_by.clone(),
            started_at: job.started_at,
            finished_at: None,
            outcome: None,
            error: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::AttemptOutcome;

    #[test]
    fn outcomes_round_trip_through_strings() {
        for outcome in AttemptOutcome::ALL {
            assert_eq!(outcome.as_str().parse::<AttemptOutcome>().unwrap(), outcome);
        }
        assert!("lost".parse::<AttemptOutcome>().is_err());
    }
}
