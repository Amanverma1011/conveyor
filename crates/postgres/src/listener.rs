use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgListener, PgNotification};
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
    spawn_listener(pool, move |ready| {
        if ready.is_none_or(|ready| ready == queue) {
            wake.notify_one();
        }
    })
}

/// Calls `on_ready` with the name of each queue in which a job becomes ready, and with
/// `None` when notifications may have been lost, so every queue is worth a look.
pub fn spawn_listener(
    pool: PgPool,
    on_ready: impl Fn(Option<&str>) + Send + Sync + 'static,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff = Duration::from_millis(250);
        loop {
            match listen(&pool, &on_ready).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(%error, ?backoff, "NOTIFY listener failed; reconnecting");
                    // nothing should wait a full poll interval for a notification we may
                    // have missed
                    on_ready(None);
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                }
            }
        }
    })
}

async fn listen(pool: &PgPool, on_ready: &impl Fn(Option<&str>)) -> Result<(), sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(NOTIFY_CHANNEL).await?;
    tracing::debug!("listening for job notifications");
    loop {
        // `None` means the connection was lost and is open again
        let notification = listener.try_recv().await?;
        on_ready(notification.as_ref().map(PgNotification::payload));
    }
}
