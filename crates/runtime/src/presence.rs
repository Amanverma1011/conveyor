//! Keeps a worker's session announced while it claims jobs.

use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{JobStore, WorkerSession};
use tokio::task::JoinHandle;
use uuid::Uuid;

/// Longest a stopping worker spends removing its session. After that the session
/// goes stale by itself.
const FORGET_TIMEOUT: Duration = Duration::from_secs(2);

/// Announces a session until stopped or dropped.
pub(crate) struct Presence<S> {
    store: Arc<S>,
    session_id: Uuid,
    announcer: JoinHandle<()>,
}

impl<S: JobStore> Presence<S> {
    pub(crate) fn start(store: Arc<S>, session: WorkerSession) -> Self {
        let session_id = session.session_id;
        let announcer = tokio::spawn(announce(Arc::clone(&store), session));
        Self {
            store,
            session_id,
            announcer,
        }
    }

    /// Stops announcing and removes the session.
    pub(crate) async fn stop(mut self) {
        self.announcer.abort();
        // wait for the abort, so an announcement cannot land after the removal; the
        // only error here is that cancellation
        let _ = (&mut self.announcer).await;
        match tokio::time::timeout(FORGET_TIMEOUT, self.store.forget_worker(self.session_id)).await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "could not remove the worker session"),
            Err(_) => tracing::warn!("removing the worker session timed out"),
        }
    }
}

impl<S> Drop for Presence<S> {
    fn drop(&mut self) {
        self.announcer.abort();
    }
}

async fn announce<S: JobStore>(store: Arc<S>, session: WorkerSession) {
    let mut ticker = tokio::time::interval(WorkerSession::ANNOUNCE_EVERY);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        // presence only feeds a gauge: a failure is logged and the next tick retries
        if let Err(error) = store.announce_worker(&session).await {
            tracing::warn!(%error, "could not announce the worker");
        }
    }
}
