use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// Channel the store notifies on whenever a job becomes ready now. The payload is
/// the queue name.
pub const NOTIFY_CHANNEL: &str = "conveyor_jobs";

/// Wakes `wake` whenever a job becomes ready in `queue`.
///
/// NOTIFY is an optimisation, not a guarantee: notifications are lost while the
/// listener reconnects, so workers still poll on an interval. The listener just
/// cuts pickup latency from "poll interval" to "a few milliseconds".
pub fn spawn_wakeup_listener(pool: PgPool, queue: String, wake: Arc<Notify>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff = Duration::from_millis(250);
        loop {
            match listen(&pool, &queue, &wake).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(%error, ?backoff, "NOTIFY listener failed; reconnecting");
                    // wake workers once so nothing waits a full poll interval for a
                    // notification we may have missed.
                    wake.notify_one();
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                }
            }
        }
    })
}

async fn listen(pool: &PgPool, queue: &str, wake: &Notify) -> Result<(), sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(NOTIFY_CHANNEL).await?;
    tracing::debug!(queue, "listening for job notifications");
    loop {
        let notification = listener.recv().await?;
        if notification.payload() == queue {
            wake.notify_one();
        }
    }
}
