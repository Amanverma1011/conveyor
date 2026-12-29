//! Token bucket for the request rate of one API key on one replica.

use std::time::{Duration, Instant};

/// Holds up to one second's worth of requests.
pub(crate) struct Bucket {
    rate: f64,
    tokens: f64,
    refilled: Instant,
}

impl Bucket {
    pub(crate) fn new(per_second: u32) -> Self {
        let rate = f64::from(per_second.max(1));
        Self {
            rate,
            tokens: rate,
            refilled: Instant::now(),
        }
    }

    /// Takes one token, or says how long until there is one.
    pub(crate) fn take(&mut self) -> Result<(), Duration> {
        self.take_at(Instant::now())
    }

    fn take_at(&mut self, now: Instant) -> Result<(), Duration> {
        let since = now.saturating_duration_since(self.refilled);
        self.tokens = (self.tokens + since.as_secs_f64() * self.rate).min(self.rate);
        self.refilled = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            Ok(())
        } else {
            Err(Duration::from_secs_f64((1.0 - self.tokens) / self.rate))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_allows_the_rate_and_no_more() {
        let start = Instant::now();
        let mut bucket = Bucket::new(5);
        bucket.refilled = start;
        for _ in 0..5 {
            assert_eq!(bucket.take_at(start), Ok(()));
        }
        assert!(bucket.take_at(start).is_err());
        assert_eq!(bucket.take_at(start + Duration::from_millis(200)), Ok(()));
        assert!(bucket.take_at(start + Duration::from_millis(210)).is_err());
        // an idle hour buys one second's worth, not an hour's
        let later = start + Duration::from_secs(3600);
        let allowed = (0..100).filter(|_| bucket.take_at(later).is_ok()).count();
        assert_eq!(allowed, 5);
    }
}
