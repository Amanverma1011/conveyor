use anyhow::Context;
use axum::Router;
use axum::routing::get;
use conveyor_runtime::CancellationToken;
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use tracing_subscriber::EnvFilter;

use crate::config::LogFormat;

/// Log level when `RUST_LOG` is unset. Set `RUST_LOG=sqlx=debug` to see every
/// statement by its `--sql` name with its duration.
const DEFAULT_LOG_FILTER: &str = "info,sqlx=warn,tower_http=info";

/// Installs the global subscriber. Logs are written by a background thread, so a
/// slow stdout (a busy log collector) never blocks a request or a job. Keep the
/// returned guard alive for the life of the process: dropping it flushes and stops
/// the writer.
pub fn init_tracing(format: LogFormat) -> tracing_appender::non_blocking::WorkerGuard {
    let filter = match EnvFilter::try_from_default_env() {
        Ok(filter) => filter,
        Err(_) => EnvFilter::new(DEFAULT_LOG_FILTER),
    };
    let (writer, guard) = tracing_appender::non_blocking(std::io::stdout());
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(writer);
    match format {
        LogFormat::Json => builder.json().flatten_event(true).init(),
        LogFormat::Text => builder.init(),
    }
    guard
}

/// Installs the global Prometheus recorder. Duration histograms use buckets that
/// cover both millisecond pickups and multi-minute jobs.
pub fn install_metrics() -> anyhow::Result<PrometheusHandle> {
    let buckets = [
        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
    ];
    PrometheusBuilder::new()
        .set_buckets_for_metric(Matcher::Suffix("_seconds".into()), &buckets)
        .context("configuring histogram buckets")?
        .install_recorder()
        .context("installing Prometheus recorder")
}

/// Health and metrics on a port of their own, for API and worker pods.
pub async fn serve_ops(
    bind: String,
    metrics: PrometheusHandle,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(move || std::future::ready(metrics.render())),
        );
    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .with_context(|| format!("binding {bind}"))?;
    tracing::info!(addr = %bind, "ops endpoints listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await?;
    Ok(())
}
