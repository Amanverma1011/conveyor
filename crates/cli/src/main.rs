//! `conveyor` binary: one image, one subcommand per role.
//!
//! * `migrate` applies schema migrations (an init container of the API pod runs it)
//! * `serve`   runs the HTTP API and the maintenance loop
//! * `work`    runs a worker for one queue
//! * `bench`   measures throughput and pickup latency against a real database

mod bench;
mod config;
mod demo;
mod shutdown;
mod telemetry;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use conveyor_api::AppState;
use conveyor_api::ws::{WorkerSocketConfig, WorkerSockets};
use conveyor_postgres::{PgJobStore, PoolConfig};
use conveyor_runtime::{MaintenanceConfig, Worker, WorkerConfig, run_maintenance};

use crate::config::{Cli, Command, ServeArgs, WorkArgs};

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
        Command::Serve(args) => serve(pool, args).await,
        Command::Work(args) => work(pool, args).await,
        Command::Bench(args) => bench::run(pool, args).await,
    }
}

async fn serve(pool: sqlx::PgPool, args: ServeArgs) -> anyhow::Result<()> {
    if args.migrate {
        conveyor_postgres::migrate(&pool)
            .await
            .context("running migrations")?;
    }
    let metrics = telemetry::install_metrics()?;
    let store = Arc::new(PgJobStore::new(pool));
    let shutdown = shutdown::token().context("installing signal handlers")?;

    let ops = tokio::spawn(telemetry::serve_ops(
        args.metrics_bind.clone(),
        metrics,
        shutdown.clone(),
    ));

    let maintenance = MaintenanceConfig {
        retention: Duration::from_secs(args.retention_hours * 3600),
        // zero is the explicit "never"
        dead_retention: (args.dead_retention_hours > 0)
            .then(|| Duration::from_secs(args.dead_retention_hours * 3600)),
        observe_queues: args.observe_queues.clone(),
        ..MaintenanceConfig::default()
    };
    let maintenance_task = tokio::spawn(run_maintenance(
        Arc::clone(&store),
        maintenance,
        shutdown.clone(),
    ));

    if args.api_token.is_none() {
        tracing::warn!("CONVEYOR_API_TOKEN is not set: the API accepts unauthenticated requests");
    }
    let socket_config = WorkerSocketConfig::default();
    let socket_grace = socket_config.drain_grace + Duration::from_secs(2);
    let sockets = WorkerSockets::new(socket_config, shutdown.clone());
    let state = AppState {
        store,
        api_token: args.api_token.map(Into::into),
        sockets: sockets.clone(),
    };
    let listener = tokio::net::TcpListener::bind(&args.bind)
        .await
        .with_context(|| format!("binding {}", args.bind))?;
    tracing::info!(addr = %args.bind, "API listening");
    axum::serve(listener, conveyor_api::router(state))
        .with_graceful_shutdown(shutdown.clone().cancelled_owned())
        .await?;
    // upgraded worker sockets outlive the HTTP server; let them drain first
    if !sockets.wait(socket_grace).await {
        tracing::warn!("worker sockets still open after the drain grace; their leases will expire");
    }
    maintenance_task.await?;
    ops.await??;
    Ok(())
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
    let worker =
        Worker::new(store, demo::handlers(), config).context("invalid worker configuration")?;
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
