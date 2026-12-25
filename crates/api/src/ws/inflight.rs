//! Jobs a WebSocket worker holds, with the leases the server keeps for it. Every
//! write goes through the lease token, so the fencing rule is the same as for
//! in-process workers: an ack for an attempt that was reassigned is rejected.

use std::collections::HashMap;
use std::collections::hash_map::Entry as Slot;
use std::time::{Duration, Instant};

use conveyor_core::{
    CoreError, FailureKind, FailureOutcome, Job, JobStore, Lease, RetryPolicy, decide_failure,
};
use futures_util::future::join_all;
use uuid::Uuid;

use super::protocol::AckOutcome;

struct Held {
    lease: Lease,
    attempt: i32,
    max_attempts: i32,
    deadline: Instant,
    timeout_secs: i32,
}

/// What happened to an `ack`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AckResult {
    Recorded,
    /// The job is not held by this session for that attempt (already timed out,
    /// reassigned after a lost lease, or never sent): nothing was written.
    Stale,
}

#[derive(Default)]
pub(crate) struct InFlight {
    jobs: HashMap<Uuid, Held>,
}

impl InFlight {
    pub(crate) fn len(&self) -> usize {
        self.jobs.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    /// Starts tracking a claimed job. Returns `false` if it has no lease.
    pub(crate) fn insert(&mut self, job: &Job) -> bool {
        let Some(lease) = job.lease() else {
            return false;
        };
        let entry = Held {
            lease,
            attempt: job.attempt,
            max_attempts: job.max_attempts,
            deadline: Instant::now() + job.timeout(),
            timeout_secs: job.timeout_secs,
        };
        self.jobs.insert(job.id, entry);
        true
    }

    /// Records the worker's result for `job_id` at `attempt`.
    pub(crate) async fn ack<S: JobStore>(
        &mut self,
        store: &S,
        retry: &RetryPolicy,
        job_id: Uuid,
        attempt: i32,
        outcome: AckOutcome,
        message: Option<String>,
    ) -> Result<AckResult, CoreError> {
        let entry = match self.jobs.entry(job_id) {
            Slot::Occupied(slot) if slot.get().attempt == attempt => slot.remove(),
            _ => return Ok(AckResult::Stale),
        };
        let written = match outcome {
            AckOutcome::Ok => store.complete(entry.lease).await,
            AckOutcome::Retryable | AckOutcome::Permanent => {
                let kind = if outcome == AckOutcome::Permanent {
                    FailureKind::Permanent
                } else {
                    FailureKind::Retryable
                };
                let message = match message {
                    Some(message) => message,
                    None => format!("worker reported a {kind:?} failure without a message"),
                };
                fail(store, retry, &entry, kind, &message).await
            }
        };
        match written {
            Ok(()) => Ok(AckResult::Recorded),
            Err(CoreError::LeaseLost) => Ok(AckResult::Stale),
            Err(error) => Err(error),
        }
    }

    /// Renews every lease, concurrently, each call bounded by `budget` so a slow
    /// database cannot stall the session. Jobs whose lease was lost are dropped.
    pub(crate) async fn renew<S: JobStore>(
        &mut self,
        store: &S,
        lease_for: Duration,
        budget: Duration,
    ) {
        let renewals = self.jobs.iter().map(|(&id, entry)| async move {
            let result =
                tokio::time::timeout(budget, store.heartbeat(entry.lease, lease_for)).await;
            (id, result)
        });
        for (id, result) in join_all(renewals).await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(CoreError::LeaseLost)) => {
                    tracing::warn!(job_id = %id, "lease lost while a socket worker held the job");
                    self.jobs.remove(&id);
                }
                // recovery is the next renewal or, failing that, lease expiry
                Ok(Err(error)) => tracing::warn!(job_id = %id, %error, "lease renewal failed"),
                Err(_) => tracing::warn!(job_id = %id, "lease renewal timed out"),
            }
        }
    }

    /// Fails as retryable every job held past its `timeout_secs`.
    pub(crate) async fn expire<S: JobStore>(&mut self, store: &S, retry: &RetryPolicy) {
        let now = Instant::now();
        let expired: Vec<Uuid> = self
            .jobs
            .iter()
            .filter(|(_, e)| e.deadline <= now)
            .map(|(&id, _)| id)
            .collect();
        for id in expired {
            if let Some(entry) = self.jobs.remove(&id) {
                let message = format!("timed out after {}s", entry.timeout_secs);
                record(
                    fail(store, retry, &entry, FailureKind::Retryable, &message).await,
                    id,
                );
            }
        }
    }

    /// Fails every held job as retryable: the connection is gone.
    pub(crate) async fn fail_all<S: JobStore>(
        &mut self,
        store: &S,
        retry: &RetryPolicy,
        reason: &str,
    ) {
        for (id, entry) in self.jobs.drain() {
            record(
                fail(store, retry, &entry, FailureKind::Retryable, reason).await,
                id,
            );
        }
    }
}

async fn fail<S: JobStore>(
    store: &S,
    retry: &RetryPolicy,
    entry: &Held,
    kind: FailureKind,
    message: &str,
) -> Result<(), CoreError> {
    let decision: FailureOutcome = decide_failure(
        entry.attempt,
        entry.max_attempts,
        kind,
        retry,
        rand::random(),
    );
    store.fail(entry.lease, message, decision).await
}

/// Logs a failure write that did not go through. Nothing else can be done here:
/// the lease expires and the reaper retries the job.
fn record(result: Result<(), CoreError>, id: Uuid) {
    match result {
        Ok(()) | Err(CoreError::LeaseLost) => {}
        Err(error) => {
            tracing::error!(job_id = %id, %error, "could not record a socket worker's job outcome");
        }
    }
}
