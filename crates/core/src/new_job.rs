//! Enqueue requests and their validation.

use std::fmt::Debug;
use std::ops::RangeInclusive;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::error::{CoreError, Result};
use crate::fingerprint;
use crate::group::validate_group_key;
use conveyor_protocol::limits;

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
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub run_at: Option<OffsetDateTime>,
    /// Start this long after the database's `now()`. Relative delays are resolved by
    /// the database clock, not the caller's, so clock skew cannot shift them.
    /// Mutually exclusive with `run_at`.
    #[serde(default)]
    pub delay: Option<std::time::Duration>,
    pub idempotency_key: Option<String>,
    /// Tenant, campaign or event the job belongs to, for acting on all of them at once.
    #[serde(default)]
    pub group_key: Option<String>,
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
            group_key: None,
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
    pub fn run_at(mut self, run_at: OffsetDateTime) -> Self {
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

    #[must_use]
    pub fn group_key(mut self, key: impl Into<String>) -> Self {
        self.group_key = Some(key.into());
        self
    }

    /// Checks every field against [`limits`]. Stores call this before writing, so
    /// invalid input never reaches SQL.
    pub fn validate(&self) -> Result<()> {
        validate_queue_name(&self.queue)?;
        validate_kind(&self.kind)?;
        in_range("priority", &self.priority, &limits::PRIORITY_RANGE)?;
        in_range(
            "max_attempts",
            &self.max_attempts,
            &limits::MAX_ATTEMPTS_RANGE,
        )?;
        in_range(
            "timeout_secs",
            &self.timeout_secs,
            &limits::TIMEOUT_SECS_RANGE,
        )?;
        self.validate_start()?;
        if let Some(key) = &self.idempotency_key {
            validate_idempotency_key(key)?;
        }
        if let Some(key) = &self.group_key {
            validate_group_key(key)?;
        }
        validate_payload(&self.payload)
    }

    /// Hash of the request, stored next to its idempotency key. A second request with
    /// the same key must have the same fingerprint.
    pub fn fingerprint(&self) -> String {
        fingerprint::of(self)
    }

    fn validate_start(&self) -> Result<()> {
        if self.run_at.is_some() && self.delay.is_some() {
            return Err(CoreError::validation("set run_at or delay, not both"));
        }
        match self.delay {
            Some(delay) if delay.as_secs() > limits::MAX_DELAY_SECS => Err(CoreError::validation(
                format!("delay must be at most {} seconds", limits::MAX_DELAY_SECS),
            )),
            _ => Ok(()),
        }
    }
}

fn in_range<T: PartialOrd + Debug>(name: &str, value: &T, range: &RangeInclusive<T>) -> Result<()> {
    if range.contains(value) {
        Ok(())
    } else {
        Err(CoreError::validation(format!(
            "{name} must be in {range:?}"
        )))
    }
}

pub(crate) fn validate_kind(kind: &str) -> Result<()> {
    if kind.is_empty() || kind.len() > limits::MAX_KIND_LEN {
        return Err(CoreError::validation(format!(
            "kind must be 1..={} bytes",
            limits::MAX_KIND_LEN
        )));
    }
    if kind.chars().any(char::is_control) {
        return Err(CoreError::validation(
            "kind must not contain control characters",
        ));
    }
    Ok(())
}

fn validate_idempotency_key(key: &str) -> Result<()> {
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
    Ok(())
}

fn validate_payload(payload: &serde_json::Value) -> Result<()> {
    if json_contains_nul(payload) {
        return Err(CoreError::validation(
            "payload must not contain NUL characters (\\u0000) in strings or keys",
        ));
    }
    let len = serde_json::to_vec(payload)
        .map_err(|e| CoreError::validation(format!("payload cannot be encoded: {e}")))?
        .len();
    if len > limits::MAX_PAYLOAD_BYTES {
        return Err(CoreError::validation(format!(
            "payload is {len} bytes; the limit is {}",
            limits::MAX_PAYLOAD_BYTES
        )));
    }
    Ok(())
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
        assert!(
            delayed
                .run_at(OffsetDateTime::now_utc())
                .validate()
                .is_err()
        );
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
}
