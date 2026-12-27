//! What a worker asks for when it claims jobs.

use std::time::Duration;

use crate::job::Job;

/// A claim request.
#[derive(Debug, Clone)]
pub struct ClaimRequest<'a> {
    pub queue: &'a str,
    pub worker_id: &'a str,
    /// Only jobs of these kinds. `None` takes any kind.
    pub kinds: Option<&'a [String]>,
    /// Most jobs to take.
    pub limit: u32,
    /// How many of `limit` go to the oldest ready jobs whatever their priority, so a
    /// steady stream of urgent jobs cannot starve the rest.
    pub oldest: u32,
    pub lease_for: Duration,
}

/// What a claim got.
#[derive(Debug, Clone, Default)]
pub struct Claimed {
    /// Leased to the worker, highest priority first.
    pub jobs: Vec<Job>,
    /// Set when jobs are ready but a rate or concurrency limit holds them back: claim
    /// again after this long, or when one of the worker's own jobs ends.
    pub retry_in: Option<Duration>,
}

/// How many of `limit` slots are reserved for the oldest jobs at `share` (0 to 1).
/// `unit` is a random number in `[0, 1)` that settles the fraction, so a worker that
/// claims one job at a time still reserves its share over many claims.
pub fn oldest_slots(limit: u32, share: f64, unit: f64) -> u32 {
    let exact = f64::from(limit) * share.clamp(0.0, 1.0);
    let whole = (0..=limit)
        .rev()
        .find(|&n| f64::from(n) <= exact)
        .unwrap_or(0);
    let extra = u32::from(unit < exact - f64::from(whole));
    (whole + extra).min(limit)
}

#[cfg(test)]
mod tests {
    use super::oldest_slots;

    #[test]
    fn the_share_holds_on_average_for_any_batch_size() {
        assert_eq!(oldest_slots(20, 0.1, 0.99), 2);
        assert_eq!(oldest_slots(16, 0.1, 0.5), 2);
        assert_eq!(oldest_slots(16, 0.1, 0.7), 1);
        assert_eq!(oldest_slots(1, 0.1, 0.05), 1);
        assert_eq!(oldest_slots(1, 0.1, 0.5), 0);
        assert_eq!(oldest_slots(8, 0.0, 0.0), 0);
        assert_eq!(oldest_slots(8, 1.0, 0.0), 8);
        assert_eq!(oldest_slots(0, 0.5, 0.0), 0);
    }
}
