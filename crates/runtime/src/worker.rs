use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use conveyor_core::{CoreError, FailureOutcome, Job, JobStore, Lease, RetryPolicy, decide_failure};
use tokio::sync::Notify;
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::handler::{HandlerFn, HandlerResult, Handlers, JobContext, JobError};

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
    config: WorkerConfig,
    wake: Arc<Notify>,
}

/// What happened to one attempt, after the handler returned.
enum Attempt {
    Finished(HandlerResult),
    LeaseLost,
}

impl<S: JobStore> Worker<S> {
    /// Fails if `config` is invalid (see [`WorkerConfig::validate`]).
    pub fn new(store: Arc<S>, handlers: Handlers, config: WorkerConfig) -> Result<Self, CoreError> {
        config.validate()?;
        Ok(Self {
            store,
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
        let mut db_backoff = Duration::from_millis(100);
        tracing::info!(queue = %config.queue, worker = %config.worker_id, concurrency = config.concurrency, "worker started");

        while !shutdown.is_cancelled() {
            while in_flight.try_join_next().is_some() {}
            metrics::gauge!("conveyor_worker_in_flight", "queue" => config.queue.clone())
                .set(in_flight.len() as f64);

            let free = config.concurrency - in_flight.len();
            if free == 0 {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    _ = in_flight.join_next() => continue,
                }
            }

            let want = u32::try_from(free)
                .unwrap_or(u32::MAX)
                .min(config.claim_batch);
            match self
                .store
                .claim(&config.queue, &config.worker_id, want, config.lease)
                .await
            {
                Ok(jobs) if jobs.is_empty() => {
                    db_backoff = Duration::from_millis(100);
                    tokio::select! {
                        () = shutdown.cancelled() => break,
                        () = self.wake.notified() => {}
                        () = tokio::time::sleep(config.poll_interval) => {}
                    }
                }
                Ok(jobs) => {
                    db_backoff = Duration::from_millis(100);
                    for job in jobs {
                        in_flight.spawn(execute(
                            Arc::clone(&self.store),
                            Arc::clone(&self.handlers),
                            config.retry,
                            config.lease,
                            job,
                        ));
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, ?db_backoff, "claim failed; backing off");
                    tokio::select! {
                        () = shutdown.cancelled() => break,
                        () = tokio::time::sleep(db_backoff) => {}
                    }
                    db_backoff = (db_backoff * 2).min(Duration::from_secs(5));
                }
            }
        }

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

/// Runs one claimed job to a recorded outcome.
async fn execute<S: JobStore>(
    store: Arc<S>,
    handlers: Arc<Handlers>,
    retry: RetryPolicy,
    lease_for: Duration,
    job: Job,
) {
    let Some(lease) = job.lease() else {
        tracing::error!(job_id = %job.id, "claimed job has no lease; skipping");
        return;
    };
    let queue = job.queue.clone();
    let kind = job.kind.clone();
    let handler = handlers.get(&kind);
    // clients choose kinds, so only registered ones become metric labels; anything
    // else would let a client create unbounded time series
    let kind_label = if handler.is_some() {
        kind.clone()
    } else {
        "unknown".to_owned()
    };
    if let Some(started) = job.started_at {
        let waited = (started - job.run_at).to_std().unwrap_or_default();
        metrics::histogram!("conveyor_job_wait_seconds", "queue" => queue.clone())
            .record(waited.as_secs_f64());
    }

    let clock = Instant::now();
    let attempt = match handler {
        Some(handler) => run_with_lease(store.as_ref(), handler, &job, lease, lease_for).await,
        // retryable, not permanent: during a rolling deploy an old worker can claim a
        // kind only the new release knows, and the job must survive until a new
        // worker takes it.
        None => Attempt::Finished(Err(JobError::retryable(format!(
            "no handler registered for kind `{kind}` on this worker"
        )))),
    };
    metrics::histogram!("conveyor_job_duration_seconds", "queue" => queue.clone(), "kind" => kind_label.clone())
        .record(clock.elapsed().as_secs_f64());

    let (outcome, recorded) = match attempt {
        Attempt::LeaseLost => ("lease_lost", Ok(())),
        Attempt::Finished(Ok(())) => ("succeeded", store.complete(lease).await),
        Attempt::Finished(Err(error)) => {
            let decision = decide_failure(
                job.attempt,
                job.max_attempts,
                error.kind,
                &retry,
                rand::random(),
            );
            let label = match decision {
                FailureOutcome::RetryAfter(_) => "retried",
                FailureOutcome::Dead => "dead",
            };
            tracing::warn!(job_id = %job.id, %kind, attempt = job.attempt, error = %error.message, outcome = label, "job failed");
            (label, store.fail(lease, &error.message, decision).await)
        }
    };

    let outcome = match recorded {
        Ok(()) => outcome,
        Err(CoreError::LeaseLost) => {
            tracing::warn!(job_id = %job.id, "lease lost before the result was saved; another worker owns the job now");
            "lease_lost"
        }
        Err(error) => {
            // The lease will expire and the reaper will retry the job.
            tracing::error!(job_id = %job.id, %error, "could not record job outcome");
            "record_failed"
        }
    };
    metrics::counter!("conveyor_jobs_total", "queue" => queue, "kind" => kind_label, "outcome" => outcome).increment(1);
}

/// Runs the handler in its own task (so a panic is contained and reported as a
/// retryable failure), enforces the job timeout, and keeps the lease alive.
///
/// The handler, the deadline and the heartbeat loop are separate futures raced in
/// one `select!`, so a slow heartbeat never delays the timeout or the handler's
/// result.
async fn run_with_lease<S: JobStore>(
    store: &S,
    handler: HandlerFn,
    job: &Job,
    lease: Lease,
    lease_for: Duration,
) -> Attempt {
    let timeout = job.timeout();
    let mut task = AbortOnDrop(tokio::spawn(handler.as_ref()(JobContext {
        job: job.clone(),
    })));
    tokio::select! {
        joined = &mut task => Attempt::Finished(match joined {
            Ok(result) => result,
            Err(e) if e.is_panic() => Err(JobError::retryable("handler panicked")),
            Err(_) => Err(JobError::retryable("handler task was cancelled")),
        }),
        () = tokio::time::sleep(timeout) => {
            task.abort();
            Attempt::Finished(Err(JobError::retryable(format!("timed out after {}s", timeout.as_secs()))))
        }
        end = keep_lease(store, lease, lease_for) => {
            task.abort();
            match end {
                LeaseEnd::Lost => tracing::warn!(job_id = %job.id, "lease lost while running; abandoning this attempt"),
                LeaseEnd::Expired => tracing::warn!(job_id = %job.id, "could not renew the lease before it expired; abandoning this attempt"),
            }
            Attempt::LeaseLost
        }
    }
}

/// Why [`keep_lease`] stopped.
enum LeaseEnd {
    /// The store says another worker owns the job now.
    Lost,
    /// Heartbeats kept failing until the lease ran out. The reaper may hand the job
    /// to another worker at any moment, so this attempt must stop.
    Expired,
}

/// Renews the lease every third of its length until it is lost or cannot be
/// renewed in time. Only returns when the attempt must be abandoned.
async fn keep_lease<S: JobStore>(store: &S, lease: Lease, lease_for: Duration) -> LeaseEnd {
    let every = (lease_for / 3).max(Duration::from_millis(200));
    // the claim set the lease just before the attempt started
    let mut renewed = Instant::now();
    loop {
        tokio::time::sleep(every).await;
        let left = lease_for.saturating_sub(renewed.elapsed());
        let sent = Instant::now();
        match tokio::time::timeout(left, store.heartbeat(lease, lease_for)).await {
            Ok(Ok(())) => renewed = sent,
            Ok(Err(CoreError::LeaseLost)) => return LeaseEnd::Lost,
            Ok(Err(error)) => {
                tracing::warn!(job_id = %lease.job_id, %error, "heartbeat failed; will retry");
            }
            Err(_) => tracing::warn!(job_id = %lease.job_id, "heartbeat timed out; will retry"),
        }
        if renewed.elapsed() >= lease_for {
            return LeaseEnd::Expired;
        }
    }
}

/// A spawned task that is aborted when this handle is dropped. Dropping a plain
/// `JoinHandle` detaches the task, so aborting the attempt that owns it (shutdown
/// grace over) would leave the handler running with no heartbeat while another
/// worker reruns the job.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> AbortOnDrop<T> {
    fn abort(&self) {
        self.0.abort();
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> Future for AbortOnDrop<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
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
