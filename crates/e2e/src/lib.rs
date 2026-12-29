//! Shared helpers for the integration tests in `tests/`: a migrated store on
//! `TEST_DATABASE_URL`, isolated queue names, and a worker harness.

pub mod agent;
pub mod browser;
pub mod http;
pub mod sockets;

use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{Job, JobState, JobStore, NewJob, RetryPolicy};
use conveyor_postgres::{PgJobStore, PoolConfig};
use conveyor_runtime::{CancellationToken, Handlers, Worker, WorkerConfig};
use serde_json::json;
use uuid::Uuid;

/// Connects to `TEST_DATABASE_URL` and applies migrations. Tests isolate themselves
/// by using a fresh random queue name each, so they can run in parallel on one
/// database.
pub async fn store() -> PgJobStore {
    connect(database_url(), 10).await
}

/// A store in a schema of its own on a single connection, for tests that change the
/// schema or look at every row.
pub async fn private_store() -> PgJobStore {
    let schema = format!("private_{}", Uuid::new_v4().simple());
    let shared = store().await;
    // the name is generated above, never input
    sqlx::query(sqlx::AssertSqlSafe(format!("create schema {schema}")))
        .execute(shared.pool())
        .await
        .expect("create a private schema");
    let url = database_url();
    let separator = if url.contains('?') { '&' } else { '?' };
    connect(
        format!("{url}{separator}options=-csearch_path%3D{schema}"),
        1,
    )
    .await
}

fn database_url() -> String {
    std::env::var("TEST_DATABASE_URL").expect(
        "set TEST_DATABASE_URL, e.g. postgres://postgres:postgres@localhost:5432/conveyor_test (see docs/SETUP.md)",
    )
}

async fn connect(url: String, max_connections: u32) -> PgJobStore {
    let pool = conveyor_postgres::connect(&PoolConfig {
        max_connections,
        ..PoolConfig::new(url)
    })
    .await
    .expect("connect to test database");
    conveyor_postgres::migrate(&pool)
        .await
        .expect("migrate test database");
    PgJobStore::new(pool)
}

pub fn queue() -> String {
    format!("test-{}", Uuid::new_v4().simple())
}

/// Lease used by tests that do not care about expiry.
pub const LEASE: Duration = Duration::from_secs(30);

/// Tiny backoff so retry tests finish in milliseconds.
pub fn fast_retry() -> RetryPolicy {
    RetryPolicy {
        base: Duration::from_millis(10),
        max: Duration::from_millis(20),
    }
}

/// Polls until the job reaches `state`, or panics after `limit`.
pub async fn wait_for_state(store: &PgJobStore, id: Uuid, state: JobState, limit: Duration) -> Job {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let job = store.get(id).await.expect("get job");
        if job.state == state {
            return job;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "job {id} stuck in {} (wanted {state})",
            job.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Sets a schedule's next fire time into the past, as if the tick were due.
pub async fn make_schedule_due(store: &PgJobStore, name: &str) {
    sqlx::query(
        "update cron_schedules set next_run_at = now() - interval '1 second' where name = $1",
    )
    .bind(name)
    .execute(store.pool())
    .await
    .expect("make schedule due");
}

/// Worker settings for tests: fast polling, short drain, tiny backoff.
pub fn config(q: &str, id: &str) -> WorkerConfig {
    WorkerConfig {
        poll_interval: Duration::from_millis(50),
        shutdown_grace: Duration::from_secs(5),
        retry: fast_retry(),
        ..WorkerConfig::new(q, id)
    }
}

/// Starts a worker with its NOTIFY listener and returns the worker's task.
pub fn start(
    store: &Arc<PgJobStore>,
    handlers: Handlers,
    config: WorkerConfig,
    shutdown: &CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let worker = Worker::new(Arc::clone(store), handlers, config).expect("valid worker config");
    let _listener = conveyor_postgres::spawn_wakeup_listener(
        store.pool().clone(),
        worker.queue().to_owned(),
        worker.wake_handle(),
    );
    tokio::spawn(worker.run(shutdown.clone()))
}

/// Enqueues `n` jobs of kind `slow` and returns their ids.
pub async fn enqueue_slow(store: &PgJobStore, q: &str, n: usize) -> Vec<Uuid> {
    let mut ids = Vec::new();
    for _ in 0..n {
        ids.push(
            store
                .enqueue(NewJob::new(q, "slow", json!({})))
                .await
                .unwrap()
                .into_job()
                .id,
        );
    }
    ids
}

/// Awaits spawned tasks and returns their outputs, propagating panics. Collects them
/// first: callers pass a lazy `map` that spawns, and awaiting while iterating would run
/// the tasks one after another.
pub async fn futures_join<T: Send + 'static>(
    tasks: impl IntoIterator<Item = tokio::task::JoinHandle<T>>,
) -> Vec<T> {
    let tasks: Vec<_> = tasks.into_iter().collect();
    let mut out = Vec::with_capacity(tasks.len());
    for task in tasks {
        out.push(task.await.expect("task panicked"));
    }
    out
}
