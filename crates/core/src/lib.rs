//! Domain core of the conveyor job queue.
//!
//! This crate holds the job model, the validation rules, the retry policy, cron
//! parsing and the [`JobStore`] port. It performs no IO, so every rule here can be
//! unit tested without a database. Adapters (Postgres) implement the port; the
//! runtime and the HTTP API depend only on the port.

mod access;
mod attempt;
mod claim;
mod controls;
mod cron_dow;
mod cron_eval;
mod cron_schedule;
mod cron_zone;
mod cursor;
mod error;
mod fingerprint;
mod group;
mod job;
mod new_job;
mod operator;
mod presence;
mod retry;
mod stats;
mod store;

pub use access::{ApiKey, KeyHash, KeySecret, KeyStore, Login, NewApiKey, Role, Session};
pub use attempt::{Attempt, AttemptOutcome};
pub use claim::{ClaimRequest, Claimed, oldest_slots};
pub use controls::{Bucket, KindLimit, PauseTarget, QueueControls, validate_pause};
pub use conveyor_protocol::{JobState, limits};
pub use cron_schedule::{
    CronSchedule, NewCronSchedule, next_fire_after, normalize_cron_expr, same_fire_times,
};
pub use cursor::Cursor;
pub use error::{CoreError, Result};
pub use group::{GroupChange, GroupStats, validate_group_key};
pub use job::{EnqueueOutcome, Heartbeat, Job, Lease, ListFilter};
pub use new_job::{NewJob, validate_queue_name};
pub use operator::{AttemptTotals, ConnectedWorker, DeadAction, DeadJobs, OperatorStore};
pub use presence::{Transport, WorkerSession};
pub use retry::{FailureKind, FailureOutcome, RetryPolicy, decide_failure};
pub use stats::{QueueGauges, QueueStats};
pub use store::JobStore;
