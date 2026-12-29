//! The first frame of a session: the worker's `hello`, checked before anything
//! is claimed for it.

use axum::extract::ws::{Message, WebSocket};
use conveyor_core::{limits, validate_queue_name};
use futures_util::StreamExt;
use futures_util::stream::SplitStream;

use super::WorkerSocketConfig;
use super::frames::Close;
use conveyor_protocol::ws::{ClientMessage, PROTOCOL_VERSION, close};

const MAX_WORKER_ID_LEN: usize = 128;
const MAX_KINDS: usize = 100;

/// A validated `hello`.
#[derive(Debug)]
pub(crate) struct Hello {
    pub worker_id: String,
    pub queue: String,
    pub kinds: Vec<String>,
    pub credits: u32,
}

/// Waits for `hello` for at most the handshake timeout.
pub(crate) async fn receive(
    stream: &mut SplitStream<WebSocket>,
    config: &WorkerSocketConfig,
) -> Result<Hello, Close> {
    let first = tokio::time::timeout(config.handshake_timeout, next_text(stream))
        .await
        .map_err(|_| {
            Close::new(
                close::HANDSHAKE_TIMEOUT,
                "no hello within the handshake timeout",
            )
        })??;
    match serde_json::from_str::<ClientMessage>(&first) {
        Ok(ClientMessage::Hello {
            protocol,
            worker_id,
            queue,
            kinds,
            credits,
        }) => {
            let hello = Hello {
                worker_id,
                queue,
                kinds,
                credits,
            };
            check(protocol, &hello, config).map_err(|reason| Close::new(close::INVALID, reason))?;
            Ok(hello)
        }
        Ok(_) => Err(Close::new(close::INVALID, "the first frame must be hello")),
        Err(error) => Err(Close::new(close::INVALID, format!("bad hello: {error}"))),
    }
}

/// The next text frame. Pings and pongs at the WebSocket level are skipped; a
/// close, binary frame or error ends the handshake.
async fn next_text(stream: &mut SplitStream<WebSocket>) -> Result<String, Close> {
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(text))) => return Ok(text.to_string()),
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            Some(Ok(Message::Binary(_))) => {
                return Err(Close::new(close::INVALID, "frames must be JSON text"));
            }
            Some(Ok(Message::Close(_)) | Err(_)) | None => return Err(Close::gone()),
        }
    }
}

fn check(protocol: u32, hello: &Hello, config: &WorkerSocketConfig) -> Result<(), String> {
    if protocol != PROTOCOL_VERSION {
        return Err(format!(
            "protocol {protocol} is not supported; this server speaks {PROTOCOL_VERSION}"
        ));
    }
    if hello.worker_id.is_empty()
        || hello.worker_id.len() > MAX_WORKER_ID_LEN
        || hello.worker_id.chars().any(char::is_control)
    {
        return Err(format!(
            "worker_id must be 1..={MAX_WORKER_ID_LEN} bytes without control characters"
        ));
    }
    validate_queue_name(&hello.queue).map_err(|e| e.to_string())?;
    if hello.kinds.is_empty() || hello.kinds.len() > MAX_KINDS {
        return Err(format!("kinds must list 1..={MAX_KINDS} kinds"));
    }
    if hello
        .kinds
        .iter()
        .any(|k| k.is_empty() || k.len() > limits::MAX_KIND_LEN || k.chars().any(char::is_control))
    {
        return Err(format!(
            "each kind must be 1..={} bytes without control characters",
            limits::MAX_KIND_LEN
        ));
    }
    if !(1..=config.max_credits).contains(&hello.credits) {
        return Err(format!("credits must be 1..={}", config.max_credits));
    }
    Ok(())
}
