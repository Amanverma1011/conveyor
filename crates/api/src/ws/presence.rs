//! Announces a socket worker to the store. Presence only feeds a gauge, so every
//! failure here is logged and never ends the session.

use std::time::Duration;

use conveyor_core::{JobStore, Transport, WorkerSession};
use uuid::Uuid;

use super::handshake::Hello;

pub(crate) fn session(session_id: Uuid, hello: &Hello) -> WorkerSession {
    WorkerSession {
        session_id,
        worker_id: hello.worker_id.clone(),
        queue: hello.queue.clone(),
        kinds: hello.kinds.clone(),
        transport: Transport::WebSocket,
    }
}

/// `budget` keeps a slow database from stalling the session's heartbeats.
pub(crate) async fn announce<S: JobStore>(store: &S, session: &WorkerSession, budget: Duration) {
    match tokio::time::timeout(budget, store.announce_worker(session)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "could not announce a socket worker"),
        Err(_) => tracing::warn!("announcing a socket worker timed out"),
    }
}

/// If this fails the session goes stale by itself.
pub(crate) async fn forget<S: JobStore>(store: &S, session_id: Uuid, budget: Duration) {
    match tokio::time::timeout(budget, store.forget_worker(session_id)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "could not remove a socket worker's session"),
        Err(_) => tracing::warn!("removing a socket worker's session timed out"),
    }
}
