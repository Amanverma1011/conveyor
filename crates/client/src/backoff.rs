use std::time::Duration;

/// Exponential backoff with jitter: the wait before try `n + 1` is drawn from
/// `[d/2, d]`, where `d = min(max, base * 2^(n-1))`. Jitter keeps clients that failed
/// together from coming back together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    pub base: Duration,
    pub max: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            base: Duration::from_millis(250),
            max: Duration::from_secs(10),
        }
    }
}

impl Backoff {
    /// Wait after failed try number `failures` (from 1).
    pub(crate) fn delay(&self, failures: u32) -> Duration {
        self.delay_at(failures, rand::random())
    }

    fn delay_at(&self, failures: u32, unit: f64) -> Duration {
        let doublings = failures.saturating_sub(1).min(31);
        let ceiling = self.base.saturating_mul(1 << doublings).min(self.max);
        ceiling / 2 + (ceiling / 2).mul_f64(unit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_double_up_to_the_maximum() {
        let backoff = Backoff::default();
        let ms = |failures, unit| backoff.delay_at(failures, unit).as_millis();
        assert_eq!((ms(1, 0.0), ms(1, 1.0)), (125, 250));
        assert_eq!((ms(3, 0.0), ms(3, 1.0)), (500, 1_000));
        assert_eq!(ms(u32::MAX, 1.0), 10_000);
    }
}
