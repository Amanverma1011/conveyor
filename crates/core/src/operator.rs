//! What the dashboard needs beyond [`JobStore`]: overviews across queues, and actions of
//! an operator.

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use conveyor_protocol::limits;

use crate::cron_schedule::CronSchedule;
use crate::error::{CoreError, Result};
use crate::group::{GroupChange, validate_group_key};
use crate::job::Job;
use crate::new_job::{validate_kind, validate_queue_name};
use crate::store::JobStore;

/// Attempts of one queue that ended, since counting began. The numbers only grow.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptTotals {
    pub succeeded: i64,
    pub failed: i64,
    pub expired: i64,
    pub cancelled: i64,
}

impl AttemptTotals {
    /// Attempts that ended without a result.
    pub fn failures(&self) -> i64 {
        self.failed + self.expired
    }
}

/// A worker that is connected now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectedWorker {
    pub worker_id: String,
    pub queue: String,
    pub kinds: Vec<String>,
    /// `in_process` or `websocket`.
    pub transport: String,
    pub connected_at: OffsetDateTime,
}

/// Which dead jobs of one queue to change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadJobs {
    pub queue: String,
    pub kind: Option<String>,
    pub group_key: Option<String>,
    /// Only these, if present.
    pub ids: Option<Vec<Uuid>>,
}

impl DeadJobs {
    /// Most jobs changed by one call.
    pub const MAX_CHANGED: u32 = 10_000;

    pub fn validate(&self) -> Result<()> {
        validate_queue_name(&self.queue)?;
        if let Some(kind) = &self.kind {
            validate_kind(kind)?;
        }
        if let Some(group) = &self.group_key {
            validate_group_key(group)?;
        }
        if self
            .ids
            .as_ref()
            .is_some_and(|ids| ids.len() > limits::MAX_BATCH)
        {
            return Err(CoreError::validation(format!(
                "at most {} jobs can be picked at once",
                limits::MAX_BATCH
            )));
        }
        Ok(())
    }
}

/// What to do with dead jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadAction {
    /// Run them again with a fresh attempt budget.
    Retry,
    /// Give them up: they leave the dead list and are purged like other cancelled jobs.
    Cancel,
}

pub trait OperatorStore: JobStore {
    /// Every queue that has jobs, workers, schedules or controls, by name, at most
    /// [`limits::MAX_QUEUES_LISTED`].
    fn queues(&self) -> impl Future<Output = Result<Vec<String>>> + Send;

    /// The totals of every queue that has any.
    fn totals(&self) -> impl Future<Output = Result<Vec<(String, AttemptTotals)>>> + Send;

    /// Connected workers of one queue, or of all.
    fn workers(
        &self,
        queue: Option<&str>,
    ) -> impl Future<Output = Result<Vec<ConnectedWorker>>> + Send;

    /// How many jobs [`OperatorStore::change_dead`] would change, counted up to one more
    /// than its bound.
    fn count_dead(&self, jobs: &DeadJobs) -> impl Future<Output = Result<u64>> + Send;

    /// Retries or cancels dead jobs, at most [`DeadJobs::MAX_CHANGED`] per call.
    fn change_dead(
        &self,
        jobs: &DeadJobs,
        action: DeadAction,
    ) -> impl Future<Output = Result<GroupChange>> + Send;

    /// Pauses or resumes a schedule. A resumed schedule goes on with its next tick; ticks
    /// missed while it was paused do not fire.
    fn enable_schedule(
        &self,
        name: &str,
        enabled: bool,
    ) -> impl Future<Output = Result<CronSchedule>> + Send;

    /// Enqueues a schedule's job now, besides its ticks.
    fn run_schedule(&self, name: &str) -> impl Future<Output = Result<Job>> + Send;
}
