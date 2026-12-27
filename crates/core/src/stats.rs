//! Queue depth reporting.

use serde::{Deserialize, Serialize};

/// Live counts for one queue: what the maintenance loop exports as gauges every
/// second. Stores must answer this from indexes over live rows only, never by
/// scanning finished jobs, whose count grows until the purge runs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueGauges {
    pub queue: String,
    /// Jobs that could run right now but have no worker yet: what autoscalers watch.
    pub ready: i64,
    /// Jobs that are due but held back by a pause. Not part of `ready`.
    pub paused: i64,
    pub scheduled: i64,
    pub running: i64,
    pub dead: i64,
    /// Age of the oldest ready job: how far behind the workers are.
    pub oldest_ready_age_secs: Option<f64>,
}

/// Point-in-time counts for one queue, including finished jobs. Counting finished
/// jobs is proportional to how many are kept, so this is for on-demand requests,
/// not for a once-a-second export.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueStats {
    pub queue: String,
    pub ready: i64,
    /// Due but held back by a pause. Not part of `ready`.
    #[serde(default)]
    pub paused: i64,
    pub scheduled: i64,
    pub running: i64,
    pub succeeded: i64,
    pub dead: i64,
    pub cancelled: i64,
    /// Age of the oldest ready job: how far behind the workers are.
    pub oldest_ready_age_secs: Option<f64>,
}
