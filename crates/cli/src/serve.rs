//! `conveyor serve`: the HTTP API, the worker sockets and the maintenance loop.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, ensure};
use conveyor_api::ws::WorkerSockets;
use conveyor_api::{Access, AppState};
use conveyor_core::KeyStore;
use conveyor_postgres::PgJobStore;
use conveyor_runtime::{MaintenanceConfig, run_maintenance};

use crate::config::ServeArgs;
use crate::{shutdown, telemetry};

/// Refuses to start an API that is open to everyone, or that nobody could log in to.
async fn check_auth(args: &ServeArgs, store: &PgJobStore) -> anyhow::Result<()> {
    if args.dev_no_auth {
        tracing::warn!("--dev-no-auth: everyone who can reach the API is an admin");
        return Ok(());
    }
    let usable = args.api_token.is_some() || store.has_admin_key().await?;
    ensure!(
        usable,
        "authentication is not set up: set CONVEYOR_API_TOKEN, or create an admin key with \
         `conveyor keys create --name ops --role admin`. For local development only, \
         --dev-no-auth serves without authentication"
    );
    Ok(())
}

pub async fn run(pool: sqlx::PgPool, args: ServeArgs) -> anyhow::Result<()> {
    if args.migrate {
        conveyor_postgres::migrate(&pool)
            .await
            .context("running migrations")?;
    }
    let metrics = telemetry::install_metrics()?;
    let store = Arc::new(PgJobStore::new(pool.clone()));
    check_auth(&args, &store).await?;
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

    let socket_config = args.sockets.config();
    let socket_grace = socket_config.drain_grace + Duration::from_secs(2);
    let sockets = WorkerSockets::new(socket_config, shutdown.clone());
    let waker = sockets.clone();
    let listener_task = conveyor_postgres::spawn_listener(pool, move |queue| waker.wake(queue));
    let state = AppState {
        store,
        access: Access::new(args.auth_mode(), args.key_rate_per_sec),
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
    listener_task.abort();
    maintenance_task.await?;
    ops.await??;
    Ok(())
}
