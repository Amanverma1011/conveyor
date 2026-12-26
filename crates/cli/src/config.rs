//! Command-line and environment configuration. Every flag also reads an environment
//! variable, which is how Kubernetes passes it (`ConfigMap` and `Secret`).

use std::net::ToSocketAddrs;

use clap::{Args, Parser, Subcommand, ValueEnum};
use conveyor_core::validate_queue_name;

/// A setting that cannot work, found before the process connects to anything.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("--{flag}: {reason}")]
    Invalid { flag: &'static str, reason: String },
    #[error("set --worker-id (CONVEYOR_WORKER_ID): HOSTNAME is not set")]
    NoWorkerId,
}

fn invalid(flag: &'static str, reason: impl std::fmt::Display) -> ConfigError {
    ConfigError::Invalid {
        flag,
        reason: reason.to_string(),
    }
}

/// Longest retention accepted, in hours (ten years). Bounds the hours-to-seconds
/// conversion.
const MAX_RETENTION_HOURS: u64 = 10 * 365 * 24;

/// Accepts what the listener accepts: an address or a resolvable `host:port`.
fn check_bind(flag: &'static str, bind: &str) -> Result<(), ConfigError> {
    let mut addrs = bind
        .to_socket_addrs()
        .map_err(|e| invalid(flag, format!("`{bind}` is not host:port ({e})")))?;
    if addrs.next().is_some() {
        Ok(())
    } else {
        Err(invalid(flag, format!("`{bind}` resolves to no address")))
    }
}

fn check_hours(flag: &'static str, hours: u64) -> Result<(), ConfigError> {
    if (1..=MAX_RETENTION_HOURS).contains(&hours) {
        Ok(())
    } else {
        Err(invalid(flag, format!("must be 1..={MAX_RETENTION_HOURS}")))
    }
}

fn check_at_least_one(flag: &'static str, value: u64) -> Result<(), ConfigError> {
    if value == 0 {
        Err(invalid(flag, "must be at least 1"))
    } else {
        Ok(())
    }
}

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

impl Cli {
    /// Checks the settings of the chosen subcommand.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_at_least_one("db-max-connections", u64::from(self.db_max_connections))?;
        match &self.command {
            Command::Migrate | Command::Bench(_) => Ok(()),
            Command::Serve(args) => args.validate(),
            Command::Work(args) => args.validate(),
        }
    }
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

    /// Dead jobs older than this are deleted (default 30 days). 0 keeps them until an
    /// operator requeues them.
    #[arg(long, env = "CONVEYOR_DEAD_RETENTION_HOURS", default_value_t = 720)]
    pub dead_retention_hours: u64,

    /// Serves /metrics and /healthz on a port of its own, so the public ingress
    /// never reaches the metrics.
    #[arg(long, env = "CONVEYOR_METRICS_BIND", default_value = "0.0.0.0:9090")]
    pub metrics_bind: String,

    /// Apply migrations on startup (handy locally; in Kubernetes the API pod's
    /// init container runs `migrate`).
    #[arg(long, env = "CONVEYOR_MIGRATE_ON_START")]
    pub migrate: bool,
}

impl ServeArgs {
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("bind", &self.bind)?;
        if self.api_token.as_deref().is_some_and(str::is_empty) {
            return Err(invalid(
                "api-token",
                "is set but empty; unset it to disable auth",
            ));
        }
        for queue in &self.observe_queues {
            validate_queue_name(queue).map_err(|e| invalid("observe-queues", e))?;
        }
        check_hours("retention-hours", self.retention_hours)?;
        if self.dead_retention_hours > 0 {
            check_hours("dead-retention-hours", self.dead_retention_hours)?;
        }
        check_bind("metrics-bind", &self.metrics_bind)?;
        Ok(())
    }
}

#[derive(Debug, Args)]
pub struct WorkArgs {
    #[arg(long, env = "CONVEYOR_QUEUE", default_value = "default")]
    pub queue: String,

    #[arg(long, env = "CONVEYOR_CONCURRENCY", default_value_t = 16)]
    pub concurrency: usize,

    #[arg(long, env = "CONVEYOR_CLAIM_BATCH", default_value_t = 16)]
    pub claim_batch: u32,

    /// Share of claimed jobs, in percent, taken oldest first whatever their priority,
    /// so urgent jobs cannot starve the rest. 0 claims strictly by priority.
    #[arg(long, env = "CONVEYOR_OLDEST_PERCENT", default_value_t = 10, value_parser = clap::value_parser!(u8).range(0..=100))]
    pub oldest_percent: u8,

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
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_queue_name(&self.queue).map_err(|e| invalid("queue", e))?;
        check_at_least_one("concurrency", self.concurrency as u64)?;
        check_at_least_one("claim-batch", u64::from(self.claim_batch))?;
        check_at_least_one("lease-secs", self.lease_secs)?;
        check_bind("metrics-bind", &self.metrics_bind)?;
        if self.worker_id.as_deref().is_some_and(str::is_empty) {
            return Err(invalid("worker-id", "must not be empty"));
        }
        self.worker_id().map(|_| ())
    }

    /// `--worker-id`, or the host name plus the process id. Fails if neither is
    /// available: a made-up id would make `locked_by` useless for debugging.
    pub fn worker_id(&self) -> Result<String, ConfigError> {
        if let Some(id) = &self.worker_id {
            return Ok(id.clone());
        }
        let host = std::env::var("HOSTNAME")
            .or_else(|_| std::env::var("COMPUTERNAME"))
            .map_err(|_| ConfigError::NoWorkerId)?;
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
