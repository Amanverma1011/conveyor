//! Load test against a real Postgres. Two measurements:
//!
//! 1. Throughput: enqueue a backlog in bulk, then time how fast N workers drain it.
//! 2. Pickup latency: idle workers, jobs enqueued one at a time at a fixed rate;
//!    report percentiles of `started_at - created_at`, both read from the database
//!    clock so client timing noise does not count.
//!
//! Both runs also check correctness: every job must succeed on its first attempt.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use conveyor_core::{JobStore, NewJob};
use conveyor_postgres::PgJobStore;
use conveyor_runtime::{CancellationToken, Handlers, Worker, WorkerConfig};
use serde_json::json;
use sqlx::PgPool;

use crate::config::BenchArgs;

pub async fn run(pool: PgPool, args: BenchArgs) -> anyhow::Result<()> {
    conveyor_postgres::migrate(&pool)
        .await
        .context("running migrations")?;
    let store = Arc::new(PgJobStore::new(pool.clone()));

    let throughput = throughput(&pool, &store, &args).await?;
    let latency = latency(&pool, &store, &args).await?;

    println!();
    println!("| measurement | result |");
    println!("|---|---|");
    println!(
        "| bulk enqueue ({} jobs) | {:.0} jobs/s |",
        args.jobs, throughput.enqueue_rate
    );
    println!(
        "| drain with {} workers x {} concurrency | {:.0} jobs/s ({:.2} s) |",
        args.workers, args.concurrency, throughput.drain_rate, throughput.drain_secs
    );
    println!(
        "| pickup latency at {} jobs/s, p50 / p95 / p99 | {:.1} / {:.1} / {:.1} ms |",
        args.rate, latency[0], latency[1], latency[2]
    );
    println!("| duplicate executions | 0 (every job succeeded on attempt 1) |");
    Ok(())
}

struct Throughput {
    enqueue_rate: f64,
    drain_secs: f64,
    drain_rate: f64,
}

async fn throughput(
    pool: &PgPool,
    store: &Arc<PgJobStore>,
    args: &BenchArgs,
) -> anyhow::Result<Throughput> {
    let queue = bench_queue("tp");
    tracing::info!(jobs = args.jobs, %queue, "throughput run: enqueueing backlog");

    let started = Instant::now();
    let mut remaining = args.jobs;
    while remaining > 0 {
        let batch = remaining.min(5_000);
        let jobs = (0..batch)
            .map(|_| NewJob::new(&queue, "demo.noop", json!({})))
            .collect();
        store.enqueue_many(jobs).await?;
        remaining -= batch;
    }
    let enqueue_rate = args.jobs as f64 / started.elapsed().as_secs_f64();

    tracing::info!(workers = args.workers, "throughput run: draining");
    let started = Instant::now();
    let shutdown = CancellationToken::new();
    let workers = spawn_workers(pool, store, &queue, args, &shutdown)?;
    wait_until_done(pool, &queue, args.jobs, Duration::from_secs(600)).await?;
    let drain_secs = started.elapsed().as_secs_f64();
    stop(workers, shutdown).await;

    verify_exactly_once(pool, &queue, args.jobs).await?;
    cleanup(pool, &queue).await?;
    Ok(Throughput {
        enqueue_rate,
        drain_secs,
        drain_rate: args.jobs as f64 / drain_secs,
    })
}

async fn latency(
    pool: &PgPool,
    store: &Arc<PgJobStore>,
    args: &BenchArgs,
) -> anyhow::Result<[f64; 3]> {
    let queue = bench_queue("lat");
    let shutdown = CancellationToken::new();
    let workers = spawn_workers(pool, store, &queue, args, &shutdown)?;
    tokio::time::sleep(Duration::from_millis(500)).await; // let listeners subscribe

    tracing::info!(
        jobs = args.latency_jobs,
        rate = args.rate,
        "latency run: enqueueing at a fixed rate"
    );
    let mut ticker =
        tokio::time::interval(Duration::from_secs_f64(1.0 / f64::from(args.rate.max(1))));
    for _ in 0..args.latency_jobs {
        ticker.tick().await;
        store
            .enqueue(NewJob::new(&queue, "demo.noop", json!({})))
            .await?;
    }
    wait_until_done(pool, &queue, args.latency_jobs, Duration::from_secs(120)).await?;
    stop(workers, shutdown).await;
    verify_exactly_once(pool, &queue, args.latency_jobs).await?;

    let percentiles: Vec<f64> = sqlx::query_scalar(
        r"
        --sql bench latency percentiles
        select percentile_cont(array[0.5, 0.95, 0.99]::float8[]) within group (
            order by extract(epoch from started_at - created_at) * 1000)
        from jobs where queue = $1
        ",
    )
    .bind(&queue)
    .fetch_one(pool)
    .await?;
    cleanup(pool, &queue).await?;
    Ok([percentiles[0], percentiles[1], percentiles[2]])
}

fn bench_queue(prefix: &str) -> String {
    format!(
        "bench-{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    )
}

fn spawn_workers(
    pool: &PgPool,
    store: &Arc<PgJobStore>,
    queue: &str,
    args: &BenchArgs,
    shutdown: &CancellationToken,
) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>> {
    let mut tasks = Vec::with_capacity(args.workers * 2);
    for i in 0..args.workers {
        let config = WorkerConfig {
            concurrency: args.concurrency,
            claim_batch: args.claim_batch,
            poll_interval: Duration::from_millis(500),
            ..WorkerConfig::new(queue, format!("bench-{i}"))
        };
        let handlers = Handlers::new().register("demo.noop", |_| async { Ok(()) });
        let worker = Worker::new(Arc::clone(store), handlers, config)
            .context("invalid worker configuration")?;
        let listener = conveyor_postgres::spawn_wakeup_listener(
            pool.clone(),
            queue.to_owned(),
            worker.wake_handle(),
        );
        tasks.push(tokio::spawn(worker.run(shutdown.clone())));
        tasks.push(listener);
    }
    Ok(tasks)
}

async fn stop(tasks: Vec<tokio::task::JoinHandle<()>>, shutdown: CancellationToken) {
    shutdown.cancel();
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
}

async fn wait_until_done(
    pool: &PgPool,
    queue: &str,
    expected: usize,
    limit: Duration,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + limit;
    loop {
        let done: i64 = sqlx::query_scalar(
            "select count(*) from jobs where queue = $1 and state = 'succeeded'",
        )
        .bind(queue)
        .fetch_one(pool)
        .await?;
        if usize::try_from(done)? >= expected {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "timed out: {done}/{expected} jobs done"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn verify_exactly_once(pool: &PgPool, queue: &str, expected: usize) -> anyhow::Result<()> {
    let (succeeded, max_attempt): (i64, Option<i32>) =
        sqlx::query_as("select count(*) filter (where state = 'succeeded'), max(attempt) from jobs where queue = $1")
            .bind(queue)
            .fetch_one(pool)
            .await?;
    ensure!(
        usize::try_from(succeeded)? == expected,
        "expected {expected} succeeded jobs, found {succeeded}"
    );
    ensure!(
        max_attempt == Some(1),
        "some job ran more than once (max attempt {max_attempt:?})"
    );
    Ok(())
}

async fn cleanup(pool: &PgPool, queue: &str) -> anyhow::Result<()> {
    sqlx::query("delete from jobs where queue = $1")
        .bind(queue)
        .execute(pool)
        .await?;
    Ok(())
}
