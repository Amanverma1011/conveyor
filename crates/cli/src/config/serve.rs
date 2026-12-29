use std::time::Duration;

use clap::Args;
use conveyor_api::AuthMode;
use conveyor_api::ws::WorkerSocketConfig;
use conveyor_core::validate_queue_name;

use super::{ConfigError, check_bind, check_hours, invalid};

#[derive(Debug, Args)]
pub struct ServeArgs {
    #[arg(long, env = "CONVEYOR_BIND", default_value = "0.0.0.0:8080")]
    pub bind: String,

    /// Root token: may do everything, on every queue. Use it to create API keys, and
    /// keys for everything else.
    #[arg(long, env = "CONVEYOR_API_TOKEN", hide_env_values = true)]
    pub api_token: Option<String>,

    /// Development only: serve without any authentication.
    #[arg(long, env = "CONVEYOR_DEV_NO_AUTH", conflicts_with = "api_token")]
    pub dev_no_auth: bool,

    /// Requests per second allowed to an API key that has no rate of its own, on each
    /// API replica.
    #[arg(long, env = "CONVEYOR_KEY_RATE_PER_SEC", default_value_t = 200, value_parser = clap::value_parser!(u32).range(1..=100_000))]
    pub key_rate_per_sec: u32,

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

    #[command(flatten)]
    pub sockets: SocketArgs,
}

impl ServeArgs {
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("bind", &self.bind)?;
        if self.api_token.as_deref().is_some_and(str::is_empty) {
            return Err(invalid(
                "api-token",
                "is set but empty; unset it to use API keys only",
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
        self.sockets
            .config()
            .validate()
            .map_err(|e| invalid("socket-*", e))
    }

    pub fn auth_mode(&self) -> AuthMode {
        if self.dev_no_auth {
            AuthMode::Open
        } else {
            AuthMode::Keys {
                root_token: self.api_token.clone(),
            }
        }
    }
}

/// Timings of worker sockets. The defaults suit a LAN. On a flaky network raise the
/// silence timeout: a tight one turns packet loss into reruns.
#[derive(Debug, Args)]
#[command(next_help_heading = "Worker WebSockets")]
pub struct SocketArgs {
    /// A worker must send `hello` within this.
    #[arg(
        long = "socket-handshake-ms",
        env = "CONVEYOR_SOCKET_HANDSHAKE_MS",
        default_value_t = 2_000
    )]
    pub handshake_ms: u64,

    /// How often workers send `ping`.
    #[arg(
        long = "socket-ping-ms",
        env = "CONVEYOR_SOCKET_PING_MS",
        default_value_t = 1_000
    )]
    pub ping_ms: u64,

    /// A connection silent for longer is closed.
    #[arg(
        long = "socket-silence-ms",
        env = "CONVEYOR_SOCKET_SILENCE_MS",
        default_value_t = 2_500
    )]
    pub silence_ms: u64,

    /// How often silence and job timeouts are checked.
    #[arg(
        long = "socket-sweep-ms",
        env = "CONVEYOR_SOCKET_SWEEP_MS",
        default_value_t = 500
    )]
    pub sweep_ms: u64,

    /// Lease the API holds for each job it sends, renewed every third.
    #[arg(
        long = "socket-lease-secs",
        env = "CONVEYOR_SOCKET_LEASE_SECS",
        default_value_t = 10
    )]
    pub lease_secs: u64,
}

impl SocketArgs {
    pub fn config(&self) -> WorkerSocketConfig {
        WorkerSocketConfig {
            handshake_timeout: Duration::from_millis(self.handshake_ms),
            ping_interval: Duration::from_millis(self.ping_ms),
            silence_timeout: Duration::from_millis(self.silence_ms),
            sweep_interval: Duration::from_millis(self.sweep_ms),
            lease: Duration::from_secs(self.lease_secs),
            ..WorkerSocketConfig::default()
        }
    }
}
