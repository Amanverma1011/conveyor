use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{
    ClaimRequest, Claimed, CoreError, JobStore, RetryPolicy, Transport, WorkerSession, oldest_slots,
};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::attempt::execute;
use crate::handler::Handlers;
use crate::presence::Presence;

/// Shortest lease accepted. Heartbeats go out every third of the lease, so shorter
/// leases mostly measure network jitter.
const MIN_LEASE: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub queue: String,
    /// Unique per process, e.g. the pod name. Stored as `locked_by` for debugging.
    pub worker_id: String,
    /// Most jobs this worker runs at the same time. This is the backpressure knob:
    /// the worker never claims more than it has free slots for.
    pub concurrency: usize,
    /// Most jobs taken in one claim query.
    pub claim_batch: u32,
    /// Share of claimed jobs (0 to 1) taken oldest first whatever their priority.
    pub oldest_share: f64,
    /// How long a claimed job stays leased without a heartbeat. Heartbeats renew it
    /// every third of this, so a crashed worker's jobs are retried this long after
    /// the crash. Independent of each job's `timeout_secs`, which bounds the run.
    pub lease: Duration,
    /// Fallback poll when no NOTIFY arrives.
    pub poll_interval: Duration,
    /// How long shutdown waits for in-flight jobs before abandoning them.
    pub shutdown_grace: Duration,
    pub retry: RetryPolicy,
}

impl WorkerConfig {
    /// Rejects settings that would start a worker that can never run a job.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.concurrency == 0 {
            return Err(CoreError::validation(
                "worker concurrency must be at least 1",
            ));
        }
        if self.lease < MIN_LEASE {
            return Err(CoreError::validation(format!(
                "worker lease must be at least {MIN_LEASE:?}"
            )));
        }
        if !(0.0..=1.0).contains(&self.oldest_share) {
            return Err(CoreError::validation(
                "oldest_share must be between 0 and 1",
            ));
        }
        if self.claim_batch == 0 {
            return Err(CoreError::validation(
                "worker claim batch must be at least 1",
            ));
        }
        Ok(())
    }

    pub fn new(queue: impl Into<String>, worker_id: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            worker_id: worker_id.into(),
            concurrency: 16,
            claim_batch: 16,
            oldest_share: 0.1,
            lease: Duration::from_secs(10),
            poll_interval: Duration::from_secs(1),
            shutdown_grace: Duration::from_secs(25),
            retry: RetryPolicy::default(),
        }
    }
}

/// Claims jobs from one queue and runs them on the Tokio runtime.
///
/// One claim loop per worker keeps database load at one query per batch rather than
/// one per job slot. Each job runs in its own task with a heartbeat that keeps its
/// lease alive; if the lease is lost the job's work is dropped, never committed.
pub struct Worker<S> {
    store: Arc<S>,
    handlers: Arc<Handlers>,
    /// The kinds that have a handler: the only jobs this worker claims.
    kinds: Vec<String>,
    config: WorkerConfig,
    wake: Arc<Notify>,
}

const MIN_DB_BACKOFF: Duration = Duration::from_millis(100);
const MAX_DB_BACKOFF: Duration = Duration::from_secs(5);

/// What the claim loop waits for before its next claim.
enum Next {
    /// Every slot is busy: wait for a job to finish.
    SlotFree,
    /// Jobs were claimed: claim again at once if slots remain.
    Claimed,
    /// The queue is empty: wait for NOTIFY or the poll interval.
    Idle,
    /// Jobs are ready but a limit holds them back: also wait for one of this worker's
    /// jobs to end, or this long.
    Limited(Duration),
    /// The claim failed: wait this long.
    Backoff(Duration),
}

impl<S: JobStore> Worker<S> {
    /// Fails if `config` is invalid (see [`WorkerConfig::validate`]) or `handlers` is
    /// empty: such a worker would never claim a job.
    pub fn new(store: Arc<S>, handlers: Handlers, config: WorkerConfig) -> Result<Self, CoreError> {
        config.validate()?;
        let kinds: Vec<String> = handlers.kinds().map(str::to_owned).collect();
        if kinds.is_empty() {
            return Err(CoreError::validation(
                "a worker needs at least one registered handler",
            ));
        }
        Ok(Self {
            store,
            kinds,
            handlers: Arc::new(handlers),
            config,
            wake: Arc::new(Notify::new()),
        })
    }

    pub fn queue(&self) -> &str {
        &self.config.queue
    }

    /// Notified when new work may be available (wire it to Postgres NOTIFY).
    pub fn wake_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.wake)
    }

    /// Runs until `shutdown` is cancelled, then drains in-flight jobs for up to
    /// `shutdown_grace`. Jobs still running after that are abandoned; their leases
    /// expire and the reaper retries them, so nothing is lost.
    pub async fn run(self, shutdown: CancellationToken) {
        let config = &self.config;
        let mut in_flight: JoinSet<()> = JoinSet::new();
        let mut db_backoff = MIN_DB_BACKOFF;
        tracing::info!(queue = %config.queue, worker = %config.worker_id, concurrency = config.concurrency, "worker started");

        let presence = Presence::start(
            Arc::clone(&self.store),
            WorkerSession {
                session_id: Uuid::now_v7(),
                worker_id: config.worker_id.clone(),
                queue: config.queue.clone(),
                kinds: self.kinds.clone(),
                transport: Transport::InProcess,
            },
        );

        while !shutdown.is_cancelled() {
            while in_flight.try_join_next().is_some() {}
            metrics::gauge!("conveyor_worker_in_flight", "queue" => config.queue.clone())
                .set(in_flight.len() as f64);
            let next = self.claim_into(&mut in_flight, &mut db_backoff).await;
            let stop = match next {
                Next::Claimed => false,
                Next::SlotFree => tokio::select! {
                    () = shutdown.cancelled() => true,
                    _ = in_flight.join_next() => false,
                },
                Next::Idle => tokio::select! {
                    () = shutdown.cancelled() => true,
                    () = self.wake.notified() => false,
                    () = tokio::time::sleep(config.poll_interval) => false,
                },
                Next::Limited(delay) => tokio::select! {
                    () = shutdown.cancelled() => true,
                    () = self.wake.notified() => false,
                    Some(_) = in_flight.join_next() => false,
                    () = tokio::time::sleep(delay.min(config.poll_interval)) => false,
                },
                Next::Backoff(delay) => tokio::select! {
                    () = shutdown.cancelled() => true,
                    () = tokio::time::sleep(delay) => false,
                },
            };
            if stop {
                break;
            }
        }
        // no more claims from here on, so its kinds need another worker
        presence.stop().await;
        self.drain(in_flight).await;
    }

    /// Claims as many jobs as there are free slots (at most one batch) and starts
    /// them.
    async fn claim_into(&self, in_flight: &mut JoinSet<()>, db_backoff: &mut Duration) -> Next {
        let config = &self.config;
        let free = config.concurrency - in_flight.len();
        if free == 0 {
            return Next::SlotFree;
        }
        let want =
            u32::try_from(free).map_or(config.claim_batch, |free| free.min(config.claim_batch));
        match self
            .store
            .claim_with(ClaimRequest {
                queue: &config.queue,
                worker_id: &config.worker_id,
                kinds: Some(&self.kinds),
                limit: want,
                oldest: oldest_slots(want, config.oldest_share, rand::random()),
                lease_for: config.lease,
            })
            .await
        {
            Ok(Claimed { jobs, retry_in }) => {
                *db_backoff = MIN_DB_BACKOFF;
                if jobs.is_empty() {
                    return retry_in.map_or(Next::Idle, Next::Limited);
                }
                for job in jobs {
                    in_flight.spawn(execute(
                        Arc::clone(&self.store),
                        Arc::clone(&self.handlers),
                        config.retry,
                        config.lease,
                        job,
                    ));
                }
                Next::Claimed
            }
            Err(error) => {
                let delay = *db_backoff;
                tracing::warn!(%error, backoff = ?delay, "claim failed; backing off");
                *db_backoff = (delay * 2).min(MAX_DB_BACKOFF);
                Next::Backoff(delay)
            }
        }
    }

    /// Waits up to `shutdown_grace` for in-flight jobs, then aborts the rest.
    async fn drain(&self, mut in_flight: JoinSet<()>) {
        let config = &self.config;
        let draining = in_flight.len();
        tracing::info!(draining, grace = ?config.shutdown_grace, "worker stopping; draining in-flight jobs");
        let drained = tokio::time::timeout(config.shutdown_grace, async {
            while in_flight.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            tracing::warn!(
                abandoned = in_flight.len(),
                "grace period over; abandoned jobs will be retried after their lease expires"
            );
            in_flight.abort_all();
        }
        tracing::info!(queue = %config.queue, "worker stopped");
    }
}

#[cfg(test)]
mod tests {
    use super::WorkerConfig;

    #[test]
    fn zero_concurrency_or_claim_batch_is_rejected() {
        let config = WorkerConfig::new("q", "w");
        assert!(config.validate().is_ok());
        let idle = WorkerConfig {
            claim_batch: 0,
            ..config.clone()
        };
        assert!(idle.validate().is_err());
        let stuck = WorkerConfig {
            concurrency: 0,
            ..config
        };
        assert!(stuck.validate().is_err());
    }
}
