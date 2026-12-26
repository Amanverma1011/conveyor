//! Which workers are connected and what they can run.

use std::time::Duration;

use uuid::Uuid;

/// How a worker reaches the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// Linked against the runtime, with its own database connection.
    InProcess,
    /// Connected to the API over a WebSocket.
    WebSocket,
}

impl Transport {
    pub fn as_str(self) -> &'static str {
        match self {
            Transport::InProcess => "in_process",
            Transport::WebSocket => "websocket",
        }
    }
}

/// One running worker, as announced to the store. `session_id` is new for every
/// start or connection, so a worker that restarts under the same `worker_id` cannot
/// be removed by its predecessor's cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerSession {
    pub session_id: Uuid,
    pub worker_id: String,
    pub queue: String,
    pub kinds: Vec<String>,
    pub transport: Transport,
}

impl WorkerSession {
    /// How often a worker announces itself.
    pub const ANNOUNCE_EVERY: Duration = Duration::from_secs(5);
    /// A session silent for longer no longer counts as a worker. Three missed
    /// announcements, so one slow write does not make a worker disappear.
    pub const LIVE_FOR: Duration = Duration::from_secs(15);
}
