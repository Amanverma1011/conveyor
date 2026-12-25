//! Command-line and environment configuration. Every flag also reads an environment
//! variable, which is how Kubernetes passes it (`ConfigMap` and `Secret`).

use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(
    name = "conveyor",
    version,
    about = "A durable job queue on PostgreSQL"
)]
pub struct Cli {
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub database_url: String,

    #[arg(long, env = "CONVEYOR_DB_MAX_CONNECTIONS", default_value_t = 20)]
    pub db_max_connections: u32,

    #[arg(long, env = "CONVEYOR_LOG_FORMAT", value_enum, default_value_t = LogFormat::Text)]
    pub log_format: LogFormat,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum LogFormat {
    Text,
    Json,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Apply database migrations and exit.
    Migrate,
    /// Run the HTTP API and the maintenance loop (reaper, cron, purge).
    Serve(ServeArgs),
    /// Run a worker for one queue.
    Work(WorkArgs),
    /// Measure throughput and pickup latency against the configured database.
    Bench(BenchArgs),
}

#[derive(Debug, Args)]
pub struct ServeArgs {
    #[arg(long, env = "CONVEYOR_BIND", default_value = "0.0.0.0:8080")]
    pub bind: String,

    /// Bearer token required on /v1. Leave unset only for local development.
    #[arg(long, env = "CONVEYOR_API_TOKEN", hide_env_values = true)]
    pub api_token: Option<String>,

    /// Queues whose depth is exported on /metrics.
    #[arg(
        long,
        env = "CONVEYOR_OBSERVE_QUEUES",
        value_delimiter = ',',
        default_value = "default"
    )]
    pub observe_queues: Vec<String>,

    /// Succeeded and cancelled jobs older than this are deleted.
    #[arg(long, env = "CONVEYOR_RETENTION_HOURS", default_value_t = 168)]
    pub retention_hours: u64,

    /// Dead jobs older than this are deleted. Unset keeps them until an operator
    /// requeues them.
    #[arg(long, env = "CONVEYOR_DEAD_RETENTION_HOURS")]
    pub dead_retention_hours: Option<u64>,

    /// Apply migrations on startup (handy locally; in Kubernetes a Job does it).
    #[arg(long, env = "CONVEYOR_MIGRATE_ON_START")]
    pub migrate: bool,
}

#[derive(Debug, Args)]
pub struct WorkArgs {
    #[arg(long, env = "CONVEYOR_QUEUE", default_value = "default")]
    pub queue: String,

    #[arg(long, env = "CONVEYOR_CONCURRENCY", default_value_t = 16)]
    pub concurrency: usize,

    #[arg(long, env = "CONVEYOR_CLAIM_BATCH", default_value_t = 16)]
    pub claim_batch: u32,

    /// How long a claimed job stays leased without a heartbeat: the delay before a
    /// crashed worker's jobs are retried. Heartbeats renew it every third.
    #[arg(long, env = "CONVEYOR_LEASE_SECS", default_value_t = 10)]
    pub lease_secs: u64,

    /// Defaults to the pod name (`HOSTNAME`) plus the process id.
    #[arg(long, env = "CONVEYOR_WORKER_ID")]
    pub worker_id: Option<String>,

    /// Serves /healthz and /metrics for the worker.
    #[arg(long, env = "CONVEYOR_METRICS_BIND", default_value = "0.0.0.0:9090")]
    pub metrics_bind: String,

    /// Keep below the pod's terminationGracePeriodSeconds.
    #[arg(long, env = "CONVEYOR_SHUTDOWN_GRACE_SECS", default_value_t = 25)]
    pub shutdown_grace_secs: u64,
}

impl WorkArgs {
    /// `--worker-id`, or the host name plus the process id. Fails if neither is
    /// available: a made-up id would make `locked_by` useless for debugging.
    pub fn worker_id(&self) -> anyhow::Result<String> {
        if let Some(id) = &self.worker_id {
            return Ok(id.clone());
        }
        let host = std::env::var("HOSTNAME")
            .or_else(|_| std::env::var("COMPUTERNAME"))
            .map_err(|_| {
                anyhow::anyhow!("set --worker-id (CONVEYOR_WORKER_ID): HOSTNAME is not set")
            })?;
        Ok(format!("{host}-{}", std::process::id()))
    }
}

#[derive(Debug, Args)]
pub struct BenchArgs {
    /// Jobs in the throughput run (backlog drained as fast as possible).
    #[arg(long, default_value_t = 50_000)]
    pub jobs: usize,

    /// Worker instances, each with its own claim loop, like separate pods.
    #[arg(long, default_value_t = 4)]
    pub workers: usize,

    #[arg(long, default_value_t = 32)]
    pub concurrency: usize,

    #[arg(long, default_value_t = 32)]
    pub claim_batch: u32,

    /// Jobs in the latency run (enqueued one at a time onto idle workers).
    #[arg(long, default_value_t = 2_000)]
    pub latency_jobs: usize,

    /// Enqueue rate for the latency run, jobs per second.
    #[arg(long, default_value_t = 200)]
    pub rate: u32,
}
