//! Wire format of the worker WebSocket, protocol version 1.
//!
//! Every frame is a JSON text frame with a `type` field. Lease tokens stay on the
//! server: a worker refers to a job by `job_id` and `attempt`, and the server
//! fences its writes with the token it holds.
//!
//! ```text
//! worker                                 server
//!   hello {protocol, worker_id, queue, kinds, credits} ─►
//!                                     ◄─ hello {protocol, session_id, ...}
//!                                     ◄─ job {job_id, attempt, kind, payload, ...}
//!   ack {job_id, attempt, outcome, ...}              ─►
//!                                     ◄─ cancel {job_id, attempt}
//!   ping {t}                                         ─►
//!                                     ◄─ pong {t}
//!   drain {}   (worker shutting down)                ─►
//!                                     ◄─ drain {}   (server shutting down)
//! ```

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const PROTOCOL_VERSION: u32 = 1;

/// Close codes the server uses, in the 4000-4999 range reserved for applications.
pub mod close {
    /// No frame from the worker for longer than the silence timeout.
    pub const HEARTBEAT_TIMEOUT: u16 = 4000;
    /// A newer connection with the same worker id took over.
    pub const REPLACED: u16 = 4001;
    /// No `hello` within the handshake timeout.
    pub const HANDSHAKE_TIMEOUT: u16 = 4002;
    /// A second `hello` on the same connection.
    pub const DUPLICATE_HANDSHAKE: u16 = 4003;
    /// The worker did not read fast enough and the outbound buffer filled up.
    pub const SLOW_CONSUMER: u16 = 4004;
    /// The API key was revoked while the worker was connected.
    pub const KEY_REVOKED: u16 = 4005;
    /// Malformed or invalid message (standard "policy violation").
    pub const INVALID: u16 = 1008;
    /// The worker drained: every job it had is acknowledged (standard "normal closure").
    pub const DRAINED: u16 = 1000;
    /// The server is shutting down (standard "going away").
    pub const GOING_AWAY: u16 = 1001;
}

/// Frames a worker sends.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ClientMessage {
    Hello {
        protocol: u32,
        worker_id: String,
        queue: String,
        /// Kinds this worker can run; it is only sent jobs of these kinds.
        kinds: Vec<String>,
        /// Most unacknowledged jobs the server may send at once.
        credits: u32,
    },
    Ack {
        job_id: Uuid,
        attempt: i32,
        outcome: AckOutcome,
        /// Error message for `retryable` and `permanent`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        /// Only for `retryable`: wait at least this long before the next attempt, for
        /// example because a service answered 429.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after_secs: Option<u32>,
    },
    /// Send no more jobs. The worker acknowledges the ones it has, and the server then
    /// closes with 1000.
    Drain {},
    /// Keeps the connection alive. `t` is the worker's own clock, echoed in `pong` so
    /// the worker can measure the round trip.
    Ping { t: u64 },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AckOutcome {
    Ok,
    Retryable,
    Permanent,
}

/// Frames the server sends.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Hello {
        protocol: u32,
        session_id: Uuid,
        /// Send a `ping` this often.
        ping_interval_ms: u64,
        /// Silence longer than this closes the connection with 4000.
        silence_timeout_ms: u64,
        /// Credits granted, at most what the worker asked for.
        credits: u32,
    },
    Job {
        job_id: Uuid,
        attempt: i32,
        max_attempts: i32,
        kind: String,
        payload: serde_json::Value,
        /// The server fails the attempt as timed out if no `ack` arrives in time.
        timeout_secs: i32,
    },
    /// The server no longer holds this attempt (lease lost or not renewed in time, or
    /// the job timed out). Stop the work; an `ack` for it is ignored.
    Cancel { job_id: Uuid, attempt: i32 },
    /// Answer to a `ping`, with its `t`.
    Pong { t: u64 },
    /// Stop expecting new jobs; finish and acknowledge the ones in hand.
    Drain {},
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_frames_parse_and_reject_unknown_fields() {
        let hello = r#"{"type":"hello","protocol":1,"worker_id":"w","queue":"q","kinds":["k"],"credits":4}"#;
        assert!(matches!(
            serde_json::from_str::<ClientMessage>(hello),
            Ok(ClientMessage::Hello { credits: 4, .. })
        ));
        let ack = r#"{"type":"ack","job_id":"0190f6e4-0000-7000-8000-000000000000","attempt":1,"outcome":"permanent","message":"bad"}"#;
        assert!(matches!(
            serde_json::from_str::<ClientMessage>(ack),
            Ok(ClientMessage::Ack {
                outcome: AckOutcome::Permanent,
                ..
            })
        ));
        assert!(serde_json::from_str::<ClientMessage>(r#"{"type":"ping","t":1,"x":2}"#).is_err());
        assert!(serde_json::from_str::<ClientMessage>(r#"{"type":"nope"}"#).is_err());
    }

    #[test]
    fn server_frames_carry_their_type() {
        let pong = serde_json::to_value(ServerMessage::Pong { t: 7 }).unwrap();
        assert_eq!(pong, serde_json::json!({"type": "pong", "t": 7}));
        let drain = serde_json::to_value(ServerMessage::Drain {}).unwrap();
        assert_eq!(drain, serde_json::json!({"type": "drain"}));
    }
}
