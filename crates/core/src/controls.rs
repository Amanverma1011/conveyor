//! Controls an operator changes while the system runs: pausing, and limits per kind.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{CoreError, Result};
use crate::group::validate_group_key;
use crate::new_job::{validate_kind, validate_queue_name};
use conveyor_protocol::limits;

/// What to pause in a queue. Jobs already running are not touched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PauseTarget {
    Queue,
    Kind(String),
    Group(String),
}

impl PauseTarget {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Queue => Ok(()),
            Self::Kind(kind) => validate_kind(kind),
            Self::Group(group) => validate_group_key(group),
        }
    }
}

/// Limits for one kind in one queue, over all workers together.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KindLimit {
    pub kind: String,
    /// Most attempts started per second in the long run. Retries count.
    pub rate_per_sec: Option<f64>,
    /// Most attempts started at once after a quiet period. Defaults to one second's
    /// worth, at least 1.
    pub burst: Option<i32>,
    /// Most jobs of this kind running at the same time.
    pub max_running: Option<i32>,
}

impl KindLimit {
    /// Checks the limits and fills in the default burst.
    pub fn normalize(mut self) -> Result<Self> {
        validate_kind(&self.kind)?;
        if self.rate_per_sec.is_none() && self.max_running.is_none() {
            return Err(CoreError::validation("set rate_per_sec or max_running"));
        }
        match (self.rate_per_sec, self.burst) {
            (None, Some(_)) => return Err(CoreError::validation("burst needs rate_per_sec")),
            (Some(rate), _) if !limits::RATE_RANGE.contains(&rate) => {
                return Err(CoreError::validation(format!(
                    "rate_per_sec must be in {:?}",
                    limits::RATE_RANGE
                )));
            }
            (Some(rate), None) => {
                self.burst = (1..=limits::MAX_LIMIT).find(|&burst| f64::from(burst) >= rate);
            }
            _ => {}
        }
        for (name, value) in [("burst", self.burst), ("max_running", self.max_running)] {
            if value.is_some_and(|value| !(1..=limits::MAX_LIMIT).contains(&value)) {
                return Err(CoreError::validation(format!(
                    "{name} must be in 1..={}",
                    limits::MAX_LIMIT
                )));
            }
        }
        Ok(self)
    }
}

/// Everything set on one queue.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueControls {
    pub queue: String,
    /// The whole queue is paused.
    pub paused: bool,
    pub paused_kinds: Vec<String>,
    pub paused_groups: Vec<String>,
    pub limits: Vec<KindLimit>,
}

/// A token bucket: `rate` tokens per second up to `burst`, one token per attempt.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bucket {
    pub rate: f64,
    pub burst: f64,
    pub tokens: f64,
}

impl Bucket {
    /// Adds what `elapsed_secs` earned. A clock that went backwards earns nothing.
    #[must_use]
    pub fn refill(mut self, elapsed_secs: f64) -> Self {
        self.tokens = (self.tokens + elapsed_secs.max(0.0) * self.rate).min(self.burst);
        self
    }

    /// Whole tokens, at most `limit`.
    pub fn available(&self, limit: u32) -> u32 {
        // float to int casts saturate, but the lints cannot know that: compare instead
        (0..=limit)
            .rev()
            .find(|&n| f64::from(n) <= self.tokens)
            .unwrap_or(0)
    }

    #[must_use]
    pub fn take(mut self, count: u32) -> Self {
        self.tokens -= f64::from(count);
        self
    }

    /// Time until the next whole token.
    pub fn next_in(&self) -> Duration {
        Duration::try_from_secs_f64((1.0 - self.tokens).max(0.0) / self.rate)
            .unwrap_or(Duration::MAX)
    }
}

/// Checks a queue name together with what is changed in it.
pub fn validate_pause(queue: &str, target: &PauseTarget) -> Result<()> {
    validate_queue_name(queue)?;
    target.validate()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limit(rate: Option<f64>, burst: Option<i32>, max: Option<i32>) -> Result<KindLimit> {
        KindLimit {
            kind: "k".into(),
            rate_per_sec: rate,
            burst,
            max_running: max,
        }
        .normalize()
    }

    #[test]
    fn limits_are_checked_and_burst_defaults_to_a_second() {
        assert_eq!(limit(Some(0.2), None, None).unwrap().burst, Some(1));
        assert_eq!(limit(Some(7.5), None, None).unwrap().burst, Some(8));
        assert_eq!(limit(Some(5.0), Some(50), None).unwrap().burst, Some(50));
        assert_eq!(limit(None, None, Some(3)).unwrap().burst, None);
        for (rate, burst, max) in [
            (None, None, None),
            (None, Some(1), Some(1)),
            (Some(0.0), None, None),
            (Some(f64::NAN), None, None),
            (Some(f64::INFINITY), None, None),
            (Some(1.0), Some(0), None),
            (None, None, Some(0)),
        ] {
            assert!(
                limit(rate, burst, max).is_err(),
                "{rate:?} {burst:?} {max:?}"
            );
        }
    }

    #[test]
    fn a_bucket_never_holds_more_than_its_burst() {
        let empty = Bucket {
            rate: 2.0,
            burst: 5.0,
            tokens: 0.0,
        };
        assert_eq!(empty.available(10), 0);
        assert_eq!(empty.next_in(), Duration::from_millis(500));
        assert_eq!(empty.refill(1.75).available(10), 3);
        assert_eq!(empty.refill(1.75).available(2), 2);
        let full = empty.refill(3600.0);
        assert_eq!(full.available(10), 5);
        assert_eq!(full.take(5).available(10), 0);
        assert_eq!(full.refill(-10.0).available(10), 5);
        assert_eq!(full.next_in(), Duration::ZERO);
    }
}
