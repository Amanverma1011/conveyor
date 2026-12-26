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
    /// When the lease was last known to be good, measured before the call that set it.
    renewed: Instant,
    attempt: i32,
    max_attempts: i32,
    deadline: Instant,
    timeout_secs: i32,
}

/// An attempt the session gave up, to be cancelled on the worker.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Dropped {
    pub job_id: Uuid,
    pub attempt: i32,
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

    /// Starts tracking a job claimed by a call that began at `claimed`. Returns
    /// `false` if it has no lease.
    pub(crate) fn insert(&mut self, job: &Job, claimed: Instant) -> bool {
        let Some(lease) = job.lease() else {
            return false;
        };
        let entry = Held {
            lease,
            renewed: claimed,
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
    /// database cannot stall the session. Returns the jobs whose lease was lost.
    pub(crate) async fn renew<S: JobStore>(
        &mut self,
        store: &S,
        lease_for: Duration,
        budget: Duration,
    ) -> Vec<Dropped> {
        let sent = Instant::now();
        let mut lost = Vec::new();
        let renewals = self.jobs.iter().map(|(&id, entry)| async move {
            let result =
                tokio::time::timeout(budget, store.heartbeat(entry.lease, lease_for)).await;
            (id, result)
        });
        for (id, result) in join_all(renewals).await {
            match result {
                Ok(Ok(())) => {
                    if let Some(entry) = self.jobs.get_mut(&id) {
                        entry.renewed = sent;
                    }
                }
                Ok(Err(CoreError::LeaseLost)) => {
                    tracing::warn!(job_id = %id, "lease lost while a socket worker held the job");
                    lost.extend(self.take(id));
                }
                // recovery is the next renewal or, failing that, `drop_unrenewed`
                Ok(Err(error)) => tracing::warn!(job_id = %id, %error, "lease renewal failed"),
                Err(_) => tracing::warn!(job_id = %id, "lease renewal timed out"),
            }
        }
        lost
    }

    /// Gives up every job whose lease has run out without a renewal: the reaper may
    /// hand it to another worker at any moment. Nothing is written; the lease has
    /// already decided.
    pub(crate) fn drop_unrenewed(&mut self, lease_for: Duration) -> Vec<Dropped> {
        let expired: Vec<Uuid> = self
            .jobs
            .iter()
            .filter(|(_, e)| e.renewed.elapsed() >= lease_for)
            .map(|(&id, _)| id)
            .collect();
        for id in &expired {
            tracing::warn!(job_id = %id, "could not renew the lease before it expired; giving the job up");
        }
        expired.into_iter().filter_map(|id| self.take(id)).collect()
    }

    fn take(&mut self, job_id: Uuid) -> Option<Dropped> {
        self.jobs.remove(&job_id).map(|entry| Dropped {
            job_id,
            attempt: entry.attempt,
        })
    }

    /// Fails as retryable every job held past its `timeout_secs` and returns them.
    pub(crate) async fn expire<S: JobStore>(
        &mut self,
        store: &S,
        retry: &RetryPolicy,
    ) -> Vec<Dropped> {
        let mut dropped = Vec::new();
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
                dropped.push(Dropped {
                    job_id: id,
                    attempt: entry.attempt,
                });
            }
        }
        dropped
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
