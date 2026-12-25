//! PostgreSQL adapter for the conveyor [`JobStore`](conveyor_core::JobStore) port.
//!
//! Postgres does all the coordination: `FOR UPDATE SKIP LOCKED` lets any number of
//! workers claim without blocking each other, lease tokens fence stale workers, a
//! partial unique index makes enqueue idempotent, and `LISTEN`/`NOTIFY` wakes idle
//! workers without polling. No Redis, no `ZooKeeper`, no leader election.

mod enqueue;
mod jobs;
mod lease;
mod listener;
mod rows;
mod schedules;
mod stats;
mod store;

pub use listener::{NOTIFY_CHANNEL, spawn_wakeup_listener};
pub use store::PgJobStore;

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};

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
        .options([(
            "statement_timeout",
            format!("{}ms", config.statement_timeout.as_millis()),
        )])
        .log_slow_statements(tracing::log::LevelFilter::Warn, Duration::from_millis(500));
    PgPoolOptions::new()
        .max_connections(config.max_connections)
        .acquire_timeout(config.acquire_timeout)
        .connect_with(options)
        .await
}

/// Applies pending migrations. Safe to run from many pods at once: sqlx takes an
/// advisory lock, so one migrates and the others wait.
pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    sqlx::migrate!("./migrations").run(pool).await
}
