use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{CoreError, Result};

/// Input bounds. They live in one place so the API, the docs and the tests agree.
pub mod limits {
    pub const MAX_QUEUE_LEN: usize = 64;
    pub const MAX_KIND_LEN: usize = 128;
    pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 255;
    pub const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
    pub const PRIORITY_RANGE: std::ops::RangeInclusive<i16> = -100..=100;
    pub const MAX_ATTEMPTS_RANGE: std::ops::RangeInclusive<i32> = 1..=100;
    pub const TIMEOUT_SECS_RANGE: std::ops::RangeInclusive<i32> = 1..=86_400;
    pub const DEFAULT_MAX_ATTEMPTS: i32 = 5;
    pub const DEFAULT_TIMEOUT_SECS: i32 = 300;
    pub const MAX_LIST_LIMIT: u32 = 500;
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
    pub run_at: DateTime<Utc>,
    pub timeout_secs: i32,
    pub idempotency_key: Option<String>,
    pub lease_token: Option<Uuid>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub locked_by: Option<String>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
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
        std::time::Duration::from_secs(u64::try_from(self.timeout_secs).unwrap_or(1))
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

/// A request to enqueue a job. Build it with [`NewJob::new`] and the setters, then
/// call [`NewJob::validate`] (stores call it for you).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewJob {
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
    pub priority: i16,
    pub max_attempts: i32,
    pub timeout_secs: i32,
    /// Absolute start time. `None` (and no `delay`) means "now".
    pub run_at: Option<DateTime<Utc>>,
    /// Start this long after the database's `now()`. Relative delays are resolved by
    /// the database clock, not the caller's, so clock skew cannot shift them.
    /// Mutually exclusive with `run_at`.
    #[serde(default)]
    pub delay: Option<std::time::Duration>,
    pub idempotency_key: Option<String>,
}

impl NewJob {
    pub fn new(
        queue: impl Into<String>,
        kind: impl Into<String>,
        payload: serde_json::Value,
    ) -> Self {
        Self {
            queue: queue.into(),
            kind: kind.into(),
            payload,
            priority: 0,
            max_attempts: limits::DEFAULT_MAX_ATTEMPTS,
            timeout_secs: limits::DEFAULT_TIMEOUT_SECS,
            run_at: None,
            delay: None,
            idempotency_key: None,
        }
    }

    #[must_use]
    pub fn priority(mut self, priority: i16) -> Self {
        self.priority = priority;
        self
    }

    #[must_use]
    pub fn max_attempts(mut self, max_attempts: i32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    #[must_use]
    pub fn timeout_secs(mut self, timeout_secs: i32) -> Self {
        self.timeout_secs = timeout_secs;
        self
    }

    #[must_use]
    pub fn run_at(mut self, run_at: DateTime<Utc>) -> Self {
        self.run_at = Some(run_at);
        self
    }

    #[must_use]
    pub fn delay(mut self, delay: std::time::Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    #[must_use]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Checks every field against [`limits`]. Stores call this before writing, so
    /// invalid input never reaches SQL.
    pub fn validate(&self) -> Result<()> {
        validate_queue_name(&self.queue)?;
        if self.kind.is_empty() || self.kind.len() > limits::MAX_KIND_LEN {
            return Err(CoreError::validation(format!(
                "kind must be 1..={} bytes",
                limits::MAX_KIND_LEN
            )));
        }
        if self.kind.chars().any(char::is_control) {
            return Err(CoreError::validation(
                "kind must not contain control characters",
            ));
        }
        if !limits::PRIORITY_RANGE.contains(&self.priority) {
            return Err(CoreError::validation(format!(
                "priority must be in {:?}",
                limits::PRIORITY_RANGE
            )));
        }
        if !limits::MAX_ATTEMPTS_RANGE.contains(&self.max_attempts) {
            return Err(CoreError::validation(format!(
                "max_attempts must be in {:?}",
                limits::MAX_ATTEMPTS_RANGE
            )));
        }
        if !limits::TIMEOUT_SECS_RANGE.contains(&self.timeout_secs) {
            return Err(CoreError::validation(format!(
                "timeout_secs must be in {:?}",
                limits::TIMEOUT_SECS_RANGE
            )));
        }
        if self.run_at.is_some() && self.delay.is_some() {
            return Err(CoreError::validation("set run_at or delay, not both"));
        }
        if self
            .delay
            .is_some_and(|d| d.as_secs() > limits::MAX_DELAY_SECS)
        {
            return Err(CoreError::validation(format!(
                "delay must be at most {} seconds",
                limits::MAX_DELAY_SECS
            )));
        }
        if let Some(key) = &self.idempotency_key {
            if key.is_empty() || key.len() > limits::MAX_IDEMPOTENCY_KEY_LEN {
                return Err(CoreError::validation(format!(
                    "idempotency_key must be 1..={} bytes",
                    limits::MAX_IDEMPOTENCY_KEY_LEN
                )));
            }
            if key.contains('\0') {
                return Err(CoreError::validation(
                    "idempotency_key must not contain NUL characters",
                ));
            }
        }
        if json_contains_nul(&self.payload) {
            return Err(CoreError::validation(
                "payload must not contain NUL characters (\\u0000) in strings or keys",
            ));
        }
        let payload_len = serde_json::to_vec(&self.payload).map_or(usize::MAX, |bytes| bytes.len());
        if payload_len > limits::MAX_PAYLOAD_BYTES {
            return Err(CoreError::validation(format!(
                "payload is {payload_len} bytes; the limit is {}",
                limits::MAX_PAYLOAD_BYTES
            )));
        }
        Ok(())
    }
}

/// Postgres `jsonb` and `text` cannot store U+0000, so it is rejected up front
/// instead of failing in SQL, where it would look like an outage.
fn json_contains_nul(value: &serde_json::Value) -> bool {
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        match value {
            serde_json::Value::String(s) if s.contains('\0') => return true,
            serde_json::Value::Array(items) => pending.extend(items),
            serde_json::Value::Object(map) => {
                if map.keys().any(|key| key.contains('\0')) {
                    return true;
                }
                pending.extend(map.values());
            }
            _ => {}
        }
    }
    false
}

/// Queue names are used in metrics labels and NOTIFY payloads, so they are kept to
/// a small, safe alphabet.
pub fn validate_queue_name(queue: &str) -> Result<()> {
    let ok_len = !queue.is_empty() && queue.len() <= limits::MAX_QUEUE_LEN;
    let ok_chars = queue
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-' | b'.'));
    if ok_len && ok_chars {
        Ok(())
    } else {
        Err(CoreError::validation(format!(
            "queue must be 1..={} chars of [a-z0-9_.-]",
            limits::MAX_QUEUE_LEN
        )))
    }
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

/// Filter for listing jobs, newest first, with keyset pagination: pass the id of
/// the last job you saw as `before` to get the next page.
#[derive(Debug, Clone, Default)]
pub struct ListFilter {
    pub queue: Option<String>,
    pub state: Option<JobState>,
    pub before: Option<Uuid>,
    pub limit: u32,
}

impl ListFilter {
    pub fn effective_limit(&self) -> u32 {
        self.limit.clamp(1, limits::MAX_LIST_LIMIT)
    }
}

/// Point-in-time counts for one queue. `ready` is what autoscalers should watch:
/// jobs that could run right now but have no worker yet.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueStats {
    pub queue: String,
    pub ready: i64,
    pub scheduled: i64,
    pub running: i64,
    pub succeeded: i64,
    pub dead: i64,
    pub cancelled: i64,
    /// Age of the oldest ready job: how far behind the workers are.
    pub oldest_ready_age_secs: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn valid() -> NewJob {
        NewJob::new("emails", "email.send", json!({"to": "a@example.com"}))
    }

    #[test]
    fn defaults_are_valid() {
        assert!(valid().validate().is_ok());
    }

    #[test]
    fn rejects_bad_queue_names() {
        for queue in ["", "Emails", "has space", "semi;colon", &"q".repeat(65)] {
            let job = NewJob {
                queue: queue.to_owned(),
                ..valid()
            };
            assert!(
                job.validate().is_err(),
                "queue {queue:?} should be rejected"
            );
        }
    }

    #[test]
    fn rejects_out_of_range_numbers() {
        assert!(valid().priority(101).validate().is_err());
        assert!(valid().max_attempts(0).validate().is_err());
        assert!(valid().timeout_secs(0).validate().is_err());
        assert!(valid().timeout_secs(86_401).validate().is_err());
    }

    #[test]
    fn rejects_oversized_payload() {
        let big = "x".repeat(limits::MAX_PAYLOAD_BYTES + 1);
        let job = NewJob::new("q", "k", json!(big));
        assert!(job.validate().is_err());
    }

    #[test]
    fn run_at_and_delay_are_exclusive() {
        let delayed = valid().delay(std::time::Duration::from_secs(5));
        assert!(delayed.clone().validate().is_ok());
        assert!(delayed.run_at(Utc::now()).validate().is_err());
    }

    #[test]
    fn rejects_empty_idempotency_key() {
        assert!(valid().idempotency_key("").validate().is_err());
    }

    #[test]
    fn rejects_nul_characters() {
        assert!(valid().idempotency_key("a\0b").validate().is_err());
        let nested = NewJob::new("q", "k", json!({"a": [1, {"b": "x\u{0}y"}]}));
        assert!(nested.validate().is_err());
        let key = NewJob::new("q", "k", json!({"bad\u{0}key": 1}));
        assert!(key.validate().is_err());
        let fine = NewJob::new("q", "k", json!({"a": [1, {"b": "xy"}]}));
        assert!(fine.validate().is_ok());
    }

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
