//! Long-running loops of conveyor: the [`Worker`] that executes jobs and the
//! [`maintenance`] loop that reaps expired leases, fires cron schedules and purges
//! old rows. Both are generic over [`conveyor_core::JobStore`], so they can run
//! against any adapter.

mod attempt;
mod handler;
pub mod maintenance;
mod presence;
mod worker;

pub use handler::{HandlerResult, Handlers, JobContext, JobError};
pub use maintenance::{MaintenanceConfig, run_maintenance};
pub use worker::{Worker, WorkerConfig};

/// Re-exported so binaries do not need a direct `tokio-util` dependency.
pub use tokio_util::sync::CancellationToken;
