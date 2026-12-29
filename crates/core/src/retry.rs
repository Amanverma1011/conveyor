use std::time::Duration;

/// Why an attempt failed. Handlers choose; the reaper always reports `Retryable`
/// because a lost worker says nothing about the job itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// Transient: a timeout, a 503, a crashed worker. Try again later.
    Retryable,
    /// Retrying cannot help: bad payload, business rule violated.
    Permanent,
}

/// What the store should do with a failed attempt. The retry is a delay, not a
/// timestamp: the store adds it to the database clock, so app servers with skewed
/// clocks cannot schedule retries in the past or far future.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureOutcome {
    RetryAfter(Duration),
    Dead,
}

/// Longest wait a failure may ask for.
const MAX_REQUESTED_WAIT: Duration = Duration::from_hours(24);

impl FailureOutcome {
    /// Makes a retry wait at least as long as the failure asked for, for example with a
    /// `Retry-After` header.
    #[must_use]
    pub fn at_least(self, wait: Option<Duration>) -> Self {
        match (self, wait) {
            (Self::RetryAfter(delay), Some(wait)) => {
                Self::RetryAfter(delay.max(wait.min(MAX_REQUESTED_WAIT)))
            }
            _ => self,
        }
    }
}

/// Exponential backoff with "equal jitter".
///
/// The delay before attempt `n + 1` is drawn uniformly from `[d/2, d]` where
/// `d = min(max, base * 2^(n-1))`. Jitter spreads out retries from jobs that failed
/// together (a downstream outage), so they do not hit the recovering service in
/// lockstep. Equal jitter, unlike full jitter, never retries immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    pub base: Duration,
    pub max: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(2),
            max: Duration::from_secs(3600),
        }
    }
}

impl RetryPolicy {
    /// Delay after failed attempt number `attempt` (1-based). `unit` is a random
    /// number in `[0, 1)`; it is a parameter so the function stays pure and testable.
    pub fn delay(&self, attempt: i32, unit: f64) -> Duration {
        let exponent = u32::try_from(attempt.saturating_sub(1))
            .unwrap_or(0)
            .min(32);
        let ceiling = self
            .base
            .checked_mul(1u32 << exponent.min(31))
            .map_or(self.max, |d| d.min(self.max));
        let half = ceiling / 2;
        half + half.mul_f64(unit.clamp(0.0, 1.0))
    }
}

/// The one place that decides between retry and dead. Used by workers (handler
/// errors, timeouts, panics) and by the reaper (expired leases).
pub fn decide_failure(
    attempt: i32,
    max_attempts: i32,
    kind: FailureKind,
    policy: &RetryPolicy,
    unit: f64,
) -> FailureOutcome {
    if kind == FailureKind::Permanent || attempt >= max_attempts {
        return FailureOutcome::Dead;
    }
    FailureOutcome::RetryAfter(policy.delay(attempt, unit))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> RetryPolicy {
        RetryPolicy {
            base: Duration::from_secs(2),
            max: Duration::from_secs(60),
        }
    }

    #[test]
    fn delay_grows_exponentially_within_jitter_band() {
        let p = policy();
        for (attempt, ceiling) in [(1, 2), (2, 4), (3, 8), (4, 16)] {
            let ceiling = Duration::from_secs(ceiling);
            assert_eq!(
                p.delay(attempt, 0.0),
                ceiling / 2,
                "attempt {attempt} lower bound"
            );
            assert_eq!(
                p.delay(attempt, 1.0),
                ceiling,
                "attempt {attempt} upper bound"
            );
        }
    }

    #[test]
    fn delay_is_capped() {
        let p = policy();
        assert_eq!(p.delay(30, 1.0), Duration::from_secs(60));
        assert_eq!(p.delay(i32::MAX, 1.0), Duration::from_secs(60));
    }

    #[test]
    fn delay_never_zero() {
        assert!(policy().delay(1, 0.0) > Duration::ZERO);
    }

    #[test]
    fn permanent_failures_go_straight_to_dead() {
        let out = decide_failure(1, 10, FailureKind::Permanent, &policy(), 0.5);
        assert_eq!(out, FailureOutcome::Dead);
    }

    #[test]
    fn a_requested_wait_only_ever_lengthens_a_retry() {
        let secs = |s| Some(Duration::from_secs(s));
        let retry = FailureOutcome::RetryAfter(Duration::from_secs(10));
        assert_eq!(retry.at_least(None), retry);
        assert_eq!(retry.at_least(secs(5)), retry);
        let longer = FailureOutcome::RetryAfter(Duration::from_secs(60));
        assert_eq!(retry.at_least(secs(60)), longer);
        let capped = FailureOutcome::RetryAfter(MAX_REQUESTED_WAIT);
        assert_eq!(retry.at_least(secs(u64::MAX)), capped);
        assert_eq!(
            FailureOutcome::Dead.at_least(secs(60)),
            FailureOutcome::Dead
        );
    }

    #[test]
    fn exhausted_attempts_go_to_dead() {
        let out = decide_failure(3, 3, FailureKind::Retryable, &policy(), 0.5);
        assert_eq!(out, FailureOutcome::Dead);
    }

    #[test]
    fn retryable_failures_are_delayed() {
        match decide_failure(1, 3, FailureKind::Retryable, &policy(), 0.5) {
            FailureOutcome::RetryAfter(delay) => assert!(delay > Duration::ZERO),
            FailureOutcome::Dead => panic!("should retry"),
        }
    }
}
