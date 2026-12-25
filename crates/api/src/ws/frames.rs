//! Ending a session and writing frames to the socket.

use axum::extract::ws::{Message, WebSocket};
use futures_util::SinkExt;
use futures_util::stream::SplitSink;
use tokio::sync::mpsc;

/// Why a session ends: the close frame sent to the worker, if it is still there.
#[derive(Debug)]
pub(crate) struct Close {
    pub(crate) code: Option<u16>,
    pub(crate) reason: String,
}

impl Close {
    pub(crate) fn new(code: u16, reason: impl Into<String>) -> Self {
        Self {
            code: Some(code),
            reason: reason.into(),
        }
    }

    /// The worker closed the connection or it broke: nothing to send.
    pub(crate) fn gone() -> Self {
        Self {
            code: None,
            reason: "connection closed by the worker".to_owned(),
        }
    }
}

/// Sends queued frames until the queue closes or the socket fails.
pub(crate) async fn write_frames(
    mut sink: SplitSink<WebSocket, Message>,
    mut frames: mpsc::Receiver<Message>,
) {
    while let Some(frame) = frames.recv().await {
        if sink.send(frame).await.is_err() {
            return;
        }
    }
}
