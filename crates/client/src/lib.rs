//! Rust client for the conveyor job queue. A service needs only the URL of the API and an
//! API key; it never talks to the database.
//!
//! * [`Client`] enqueues jobs over HTTP. It retries safely: every job gets an idempotency
//!   key, so a request that was sent twice creates one job.
//! * [`Worker`] runs jobs over a WebSocket. It reconnects by itself, stops cancelled jobs,
//!   and finishes the jobs in hand when asked to stop.
//!
//! Delivery is at least once: a handler must tolerate running twice for the same job.

mod backoff;
mod connection;
mod error;
mod handler;
mod job;
mod producer;
mod session;
mod worker;

pub use backoff::Backoff;
pub use error::{ClientError, WorkerError};
pub use handler::{HandlerResult, JobContext, JobError};
pub use job::Job;
pub use producer::{Client, ClientConfig, Enqueued};
pub use worker::{Worker, WorkerConfig};

pub use conveyor_protocol::{BatchItem, JobState, JobView};
/// Re-exported so callers do not need a direct `tokio-util` dependency.
pub use tokio_util::sync::CancellationToken;
