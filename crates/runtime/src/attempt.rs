//! One attempt of one job: run the handler under its timeout, keep the lease
//! alive, and record the outcome.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use conveyor_core::{
    CoreError, FailureOutcome, Heartbeat, Job, JobStore, Lease, RetryPolicy, decide_failure,
};
use tokio::task::{JoinError, JoinHandle};

use crate::handler::{HandlerFn, HandlerResult, Handlers, JobContext, JobError};

/// What happened to one attempt, after the handler returned.
enum Attempt {
    Finished(HandlerResult),
    LeaseLost,
    Cancelled,
}

/// Runs one claimed job to a recorded outcome.
pub(crate) async fn execute<S: JobStore>(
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
    let handler = handlers.get(&job.kind);
    // clients choose kinds, so only registered ones become metric labels; anything
    // else would let a client create unbounded time series
    let kind_label = if handler.is_some() {
        job.kind.clone()
    } else {
        "unknown".to_owned()
    };
    record_wait(&job);

    let clock = Instant::now();
    let attempt = match handler {
        Some(handler) => run_with_lease(store.as_ref(), handler, &job, lease, lease_for).await,
        // workers claim only kinds they have a handler for, so this needs a store that
        // ignores the filter; retryable, so another worker can still run the job
        None => Attempt::Finished(Err(JobError::retryable(format!(
            "no handler registered for kind `{}` on this worker",
            job.kind
        )))),
    };
    metrics::histogram!("conveyor_job_duration_seconds", "queue" => job.queue.clone(), "kind" => kind_label.clone())
        .record(clock.elapsed().as_secs_f64());

    let outcome = record_outcome(store.as_ref(), &job, lease, attempt, &retry).await;
    metrics::counter!("conveyor_jobs_total", "queue" => job.queue.clone(), "kind" => kind_label, "outcome" => outcome).increment(1);
}

/// Time from `run_at` to the claim: the delay users see.
fn record_wait(job: &Job) {
    let Some(started) = job.started_at else {
        return;
    };
    // both timestamps come from the database clock, so the wait is never negative
    // unless the row was edited by hand; such a sample is skipped, not clamped
    if let Ok(waited) = Duration::try_from(started - job.run_at) {
        metrics::histogram!("conveyor_job_wait_seconds", "queue" => job.queue.clone())
            .record(waited.as_secs_f64());
    }
}

/// Saves the attempt's result and returns the outcome label for metrics.
async fn record_outcome<S: JobStore>(
    store: &S,
    job: &Job,
    lease: Lease,
    attempt: Attempt,
    retry: &RetryPolicy,
) -> &'static str {
    let (outcome, recorded) = match attempt {
        Attempt::LeaseLost => ("lease_lost", Ok(())),
        Attempt::Cancelled => {
            tracing::info!(job_id = %job.id, "job cancelled while running");
            ("cancelled", store.finish_cancelled(lease).await)
        }
        Attempt::Finished(Ok(())) => ("succeeded", store.complete(lease).await),
        Attempt::Finished(Err(error)) => {
            let decision = decide_failure(
                job.attempt,
                job.max_attempts,
                error.kind,
                retry,
                rand::random(),
            )
            .at_least(error.retry_after);
            let label = match decision {
                FailureOutcome::RetryAfter(_) => "retried",
                FailureOutcome::Dead => "dead",
            };
            tracing::warn!(job_id = %job.id, kind = %job.kind, attempt = job.attempt, error = %error.message, outcome = label, "job failed");
            (label, store.fail(lease, &error.message, decision).await)
        }
    };
    match recorded {
        Ok(()) => outcome,
        Err(CoreError::LeaseLost) => {
            tracing::warn!(job_id = %job.id, "lease lost before the result was saved; another worker owns the job now");
            "lease_lost"
        }
        // recovery is the lease: it expires and the reaper retries the job
        Err(error) => {
            tracing::error!(job_id = %job.id, %error, "could not record job outcome");
            "record_failed"
        }
    }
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
                LeaseEnd::Lost => {
                    tracing::warn!(job_id = %job.id, "lease lost while running; abandoning this attempt");
                    Attempt::LeaseLost
                }
                LeaseEnd::Expired => {
                    tracing::warn!(job_id = %job.id, "could not renew the lease before it expired; abandoning this attempt");
                    Attempt::LeaseLost
                }
                LeaseEnd::CancelRequested => Attempt::Cancelled,
            }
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
    /// An operator cancelled the job. The lease is still held.
    CancelRequested,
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
            Ok(Ok(Heartbeat::Renewed)) => renewed = sent,
            Ok(Ok(Heartbeat::CancelRequested)) => return LeaseEnd::CancelRequested,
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
