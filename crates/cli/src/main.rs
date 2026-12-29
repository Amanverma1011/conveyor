//! `conveyor` binary: one image, one subcommand per role.
//!
//! * `migrate` applies schema migrations (an init container of the API pod runs it)
//! * `serve`   runs the HTTP API and the maintenance loop
//! * `keys`    creates, lists and revokes API keys
//! * `work`    runs a worker for one queue
//! * `bench`   measures throughput and pickup latency against a real database

mod bench;
mod config;
mod demo;
mod keys;
mod serve;
mod shutdown;
mod telemetry;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, ensure};
use clap::Parser;
use conveyor_delivery::{Deliveries, Endpoints, Reach};
use conveyor_postgres::{PgJobStore, PoolConfig};
use conveyor_runtime::{Handlers, Worker, WorkerConfig};

use crate::config::{Cli, Command, WorkArgs};

// mimalloc replaces the platform allocator, so every build and platform uses the
// same one; compare with `conveyor bench` before changing it
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    cli.validate().context("invalid configuration")?;
    let _log_writer = telemetry::init_tracing(cli.log_format);

    let pool_config = PoolConfig {
        max_connections: cli.db_max_connections,
        ..PoolConfig::new(&cli.database_url)
    };
    let pool = conveyor_postgres::connect(&pool_config)
        .await
        .context("connecting to Postgres")?;

    match cli.command {
        Command::Migrate => {
            conveyor_postgres::migrate(&pool)
                .await
                .context("running migrations")?;
            tracing::info!("migrations applied");
            Ok(())
        }
        Command::Serve(args) => serve::run(pool, args).await,
        Command::Keys(args) => keys::run(&PgJobStore::new(pool), args.command).await,
        Command::Work(args) => work(pool, args).await,
        Command::Bench(args) => bench::run(pool, args).await,
    }
}

/// The demo handlers, and one per configured HTTPS endpoint.
fn handlers(args: &WorkArgs) -> anyhow::Result<Handlers> {
    let demo = demo::handlers();
    let Some(path) = &args.endpoints_file else {
        return Ok(demo);
    };
    let reach = if args.dev_insecure_endpoints {
        tracing::warn!("--dev-insecure-endpoints: deliveries may go to private addresses");
        Reach::AnywhereInsecure
    } else {
        Reach::Public
    };
    let json = std::fs::read_to_string(path)
        .with_context(|| format!("reading the endpoints file {}", path.display()))?;
    let endpoints = Endpoints::from_json(&json, reach)
        .with_context(|| format!("in the endpoints file {}", path.display()))?;
    for kind in endpoints.kinds() {
        ensure!(
            demo.kinds().all(|taken| taken != kind),
            "the endpoint for `{kind}` would replace a built-in handler"
        );
        tracing::info!(kind, "delivering over HTTPS");
    }
    Ok(Deliveries::new(endpoints)?.register(demo))
}

async fn work(pool: sqlx::PgPool, args: WorkArgs) -> anyhow::Result<()> {
    let metrics = telemetry::install_metrics()?;
    let shutdown = shutdown::token().context("installing signal handlers")?;
    let store = Arc::new(PgJobStore::new(pool.clone()));

    let config = WorkerConfig {
        concurrency: args.concurrency,
        claim_batch: args.claim_batch,
        oldest_share: f64::from(args.oldest_percent) / 100.0,
        lease: Duration::from_secs(args.lease_secs),
        shutdown_grace: Duration::from_secs(args.shutdown_grace_secs),
        ..WorkerConfig::new(&args.queue, args.worker_id()?)
    };
    let handlers = handlers(&args)?;
    let worker = Worker::new(store, handlers, config).context("invalid worker configuration")?;
    let listener =
        conveyor_postgres::spawn_wakeup_listener(pool, args.queue.clone(), worker.wake_handle());
    let ops = tokio::spawn(telemetry::serve_ops(
        args.metrics_bind.clone(),
        metrics,
        shutdown.clone(),
    ));

    worker.run(shutdown).await;
    listener.abort();
    ops.await??;
    Ok(())
}
