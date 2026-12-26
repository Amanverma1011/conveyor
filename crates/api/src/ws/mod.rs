//! Workers in any language over a WebSocket (`GET /v1/workers/connect`).
//!
//! The server claims jobs on the worker's behalf and keeps the lease tokens; the
//! worker only runs handlers and acknowledges. See [`protocol`] for the frames and
//! close codes, and ADR-016 for the design.

mod frames;
mod handshake;
mod inflight;
mod labels;
mod presence;
pub mod protocol;
mod registry;
mod session;

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::WebSocketUpgrade;
use axum::response::Response;
use conveyor_core::{JobStore, RetryPolicy};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::AppState;
use registry::Registry;

/// Largest frame a worker may send. Acks carry at most an error message.
const MAX_FRAME_BYTES: usize = 64 * 1024;

/// Timing and limits of worker sessions. The defaults suit a LAN; on flaky
/// networks raise `silence_timeout`, since tight values turn packet loss into
/// reruns.
#[derive(Debug, Clone)]
pub struct WorkerSocketConfig {
    /// The worker must send `hello` within this.
    pub handshake_timeout: Duration,
    /// How often the server sends `ping`.
    pub ping_interval: Duration,
    /// A connection silent for longer is closed with 4000.
    pub silence_timeout: Duration,
    /// How often silence and job timeouts are checked.
    pub sweep_interval: Duration,
    /// Lease the server holds for each job it sends, renewed every third.
    pub lease: Duration,
    /// How often an idle session with free credits looks for work.
    pub poll_interval: Duration,
    /// Share of claimed jobs (0 to 1) taken oldest first whatever their priority.
    pub oldest_share: f64,
    /// Most credits a worker may ask for.
    pub max_credits: u32,
    /// Frames queued for one worker before it counts as a slow consumer.
    pub outbound_buffer: usize,
    /// On shutdown, how long sessions wait for acks after sending `drain`.
    pub drain_grace: Duration,
    pub retry: RetryPolicy,
}

impl Default for WorkerSocketConfig {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(2),
            ping_interval: Duration::from_secs(1),
            silence_timeout: Duration::from_millis(2_500),
            sweep_interval: Duration::from_millis(500),
            lease: Duration::from_secs(10),
            poll_interval: Duration::from_millis(250),
            oldest_share: 0.1,
            max_credits: 256,
            outbound_buffer: 64,
            drain_grace: Duration::from_secs(20),
            retry: RetryPolicy::default(),
        }
    }
}

/// Shared state of the worker sockets on this replica.
#[derive(Clone)]
pub struct WorkerSockets {
    config: Arc<WorkerSocketConfig>,
    registry: Registry,
    shutdown: CancellationToken,
    sessions: TaskTracker,
}

impl WorkerSockets {
    /// `shutdown` makes every session send `drain` and wind down.
    pub fn new(config: WorkerSocketConfig, shutdown: CancellationToken) -> Self {
        Self {
            config: Arc::new(config),
            registry: Registry::default(),
            shutdown,
            sessions: TaskTracker::new(),
        }
    }

    /// Waits for every session to finish (after `shutdown` is cancelled), at most
    /// `limit`. Upgraded connections outlive the HTTP server's graceful shutdown,
    /// so the process must wait here before exiting.
    pub async fn wait(&self, limit: Duration) -> bool {
        self.sessions.close();
        tokio::time::timeout(limit, self.sessions.wait())
            .await
            .is_ok()
    }
}

pub(crate) async fn connect<S: JobStore>(
    State(state): State<AppState<S>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let sockets = state.sockets.clone();
    upgrade
        .max_message_size(MAX_FRAME_BYTES)
        .on_upgrade(move |socket| {
            let tracker = sockets.sessions.clone();
            tracker.track_future(session::run(socket, state.store, sockets))
        })
}
