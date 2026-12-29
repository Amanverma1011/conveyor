//! PostgreSQL adapter for the conveyor [`JobStore`](conveyor_core::JobStore) port.
//!
//! Postgres does all the coordination: `FOR UPDATE SKIP LOCKED` lets any number of
//! workers claim without blocking each other, lease tokens fence stale workers, a
//! partial unique index makes enqueue idempotent, and `LISTEN`/`NOTIFY` wakes idle
//! workers without polling. No Redis, no `ZooKeeper`, no leader election.

mod attempts;
mod batch;
mod claim;
mod completions;
mod controls;
mod enqueue;
mod groups;
mod jobs;
mod keys;
mod lease;
mod legacy_cron;
mod limits;
mod listener;
mod operator;
mod presence;
mod rows;
mod schedules;
mod stats;
mod store;

pub use enqueue::enqueue_in;
pub use listener::{NOTIFY_CHANNEL, spawn_listener, spawn_wakeup_listener};
pub use store::PgJobStore;

use std::time::Duration;

use conveyor_core::CoreError;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};

/// Statements slower than this are logged as warnings.
const SLOW_STATEMENT: Duration = Duration::from_millis(100);

/// Pool settings. Workers need about one connection per claim loop plus one per
/// in-flight write; the API needs one per concurrent request.
#[derive(Debug, Clone)]
pub struct PoolConfig {
    pub url: String,
    pub max_connections: u32,
    pub acquire_timeout: Duration,
    /// Server-side cap on any single statement, so a bad query cannot hold locks
    /// forever.
    pub statement_timeout: Duration,
}

impl PoolConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_connections: 20,
            acquire_timeout: Duration::from_secs(5),
            statement_timeout: Duration::from_secs(30),
        }
    }
}

pub async fn connect(config: &PoolConfig) -> Result<PgPool, sqlx::Error> {
    let options: PgConnectOptions = config
        .url
        .parse::<PgConnectOptions>()?
        .application_name("conveyor")
        .options([
            (
                "statement_timeout",
                format!("{}ms", config.statement_timeout.as_millis()),
            ),
            // every statement is written so that one plan fits all values. Left to
            // itself, Postgres plans the claim again each time, which takes longer than
            // running it
            ("plan_cache_mode", "force_generic_plan".to_owned()),
        ])
        // every statement starts with a `--sql name` line, which sqlx logs as its
        // summary: debug logs name and time every query, and anything over
        // SLOW_STATEMENT is a warning
        .log_statements(tracing::log::LevelFilter::Debug)
        .log_slow_statements(tracing::log::LevelFilter::Warn, SLOW_STATEMENT);
    PgPoolOptions::new()
        .max_connections(config.max_connections)
        .acquire_timeout(config.acquire_timeout)
        .connect_with(options)
        .await
}

/// Applies pending migrations, then repairs schedules saved by old releases. Safe to
/// run from many pods at once: sqlx takes an advisory lock, so one migrates and the
/// others wait; the repair locks the rows it rewrites.
pub async fn migrate(pool: &PgPool) -> Result<(), CoreError> {
    sqlx::migrate!("./migrations")
        .run(pool)
        .await
        .map_err(|error| CoreError::Store(Box::new(error)))?;
    legacy_cron::repair(pool).await
}
