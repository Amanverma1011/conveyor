use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use tokio_util::sync::CancellationToken;

use crate::backoff::Backoff;
use crate::connection::endpoint;
use crate::error::WorkerError;
use crate::handler::{HandlerResult, Handlers, JobContext};
use crate::session::{self, End};

/// A connection that lasted this long was a good one: the next failure starts the
/// backoff from the beginning.
const STABLE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Base URL of the API, e.g. `https://queue.example.com`.
    pub url: String,
    /// A `worker` key.
    pub api_key: String,
    pub queue: String,
    /// Unique per process, e.g. the pod name. A second connection with the same id
    /// replaces the first, and the replaced worker stops.
    pub worker_id: String,
    /// Most jobs at the same time, from 1 to 256.
    pub concurrency: u32,
    /// How long [`Worker::run`] waits for the jobs in hand when it is told to stop.
    pub drain_grace: Duration,
    /// Waits between reconnects.
    pub backoff: Backoff,
}

impl WorkerConfig {
    pub fn new(
        url: impl Into<String>,
        api_key: impl Into<String>,
        queue: impl Into<String>,
        worker_id: impl Into<String>,
    ) -> Self {
        Self {
            url: url.into(),
            api_key: api_key.into(),
            queue: queue.into(),
            worker_id: worker_id.into(),
            concurrency: 16,
            drain_grace: Duration::from_secs(25),
            backoff: Backoff::default(),
        }
    }
}

/// Runs the jobs of one queue whose kinds have a handler.
#[derive(Debug)]
pub struct Worker {
    pub(crate) config: WorkerConfig,
    pub(crate) handlers: Handlers,
}

impl Worker {
    pub fn new(config: WorkerConfig) -> Self {
        Self {
            config,
            handlers: Handlers::default(),
        }
    }

    /// Registers the handler for `kind`. The payload is deserialized into the handler's
    /// first argument; a payload that does not fit fails the job for good.
    ///
    /// The handler's future is dropped at its next `await` when the job is cancelled,
    /// times out, or the connection is lost.
    #[must_use]
    pub fn on<P, F, Fut>(mut self, kind: impl Into<String>, handler: F) -> Self
    where
        P: DeserializeOwned,
        F: Fn(P, JobContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.handlers.insert(kind.into(), handler);
        self
    }

    /// Runs until `shutdown` is cancelled, then finishes the jobs in hand for up to
    /// `drain_grace`. Reconnects after every lost connection. Returns an error only if
    /// going on is pointless, for example because the key was revoked.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        let url =
            endpoint(&self.config.url, "/v1/workers/connect", true).map_err(WorkerError::Config)?;
        if self.handlers.kinds().is_empty() {
            return Err(WorkerError::Config("register at least one handler".into()));
        }
        let mut failures = 0;
        while !shutdown.is_cancelled() {
            let begun = Instant::now();
            match session::run(&self, &url, &shutdown).await {
                End::Drained => break,
                End::Fatal(error) => return Err(error),
                End::Lost(reason) => {
                    if begun.elapsed() >= STABLE {
                        failures = 0;
                    }
                    failures += 1;
                    let wait = self.config.backoff.delay(failures);
                    tracing::warn!(reason, ?wait, "connection to conveyor lost; reconnecting");
                    tokio::select! {
                        () = tokio::time::sleep(wait) => {}
                        () = shutdown.cancelled() => {}
                    }
                }
            }
        }
        Ok(())
    }
}
