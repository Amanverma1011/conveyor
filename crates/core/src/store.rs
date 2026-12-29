use std::future::Future;

use std::time::Duration;

use uuid::Uuid;

use crate::attempt::Attempt;
use crate::claim::{ClaimRequest, Claimed};
use crate::controls::{KindLimit, PauseTarget, QueueControls};
use crate::cron_schedule::{CronSchedule, NewCronSchedule};
use crate::error::Result;
use crate::group::{GroupChange, GroupStats};
use crate::job::{EnqueueOutcome, Heartbeat, Job, Lease, ListFilter};
use crate::new_job::NewJob;
use crate::presence::WorkerSession;
use crate::retry::{FailureOutcome, RetryPolicy};
use crate::stats::{QueueGauges, QueueStats};

/// The storage port. The runtime and the API are written against this trait only;
/// `conveyor-postgres` is the production adapter.
///
/// Contract every implementation must keep:
/// * `claim` never hands the same attempt to two workers.
/// * A claim that starts after `pause` or `set_kind_limit` returned respects it, and
///   the limits hold over all workers together.
/// * `heartbeat`, `complete`, `fail` and `finish_cancelled` succeed only for the current lease token and
///   return [`crate::CoreError::LeaseLost`] otherwise.
/// * `enqueue` with an idempotency key already used in that queue returns the
///   existing job as [`EnqueueOutcome::Duplicate`] if the request is the same, and
///   [`crate::CoreError::Conflict`] if it is not.
/// * `enqueue_due_cron` creates at most one job per schedule tick, even when called
///   concurrently from many replicas.
pub trait JobStore: Send + Sync + 'static {
    fn enqueue(&self, job: NewJob) -> impl Future<Output = Result<EnqueueOutcome>> + Send;

    /// Enqueues up to [`crate::limits::MAX_BATCH`] jobs, all or none, and returns one
    /// outcome per job in the same order. Each job may have its own idempotency key.
    fn enqueue_batch(
        &self,
        jobs: Vec<NewJob>,
    ) -> impl Future<Output = Result<Vec<EnqueueOutcome>>> + Send;

    /// Bulk insert for high-volume producers. No idempotency keys.
    fn enqueue_many(&self, jobs: Vec<NewJob>) -> impl Future<Output = Result<u64>> + Send;

    fn get(&self, id: Uuid) -> impl Future<Output = Result<Job>> + Send;

    /// Every attempt at the job, oldest first, ending with the one in progress. The
    /// history is purged with its job.
    fn attempts(&self, id: Uuid) -> impl Future<Output = Result<Vec<Attempt>>> + Send;

    fn list(&self, filter: ListFilter) -> impl Future<Output = Result<Vec<Job>>> + Send;

    /// Atomically takes ready jobs, highest priority and oldest `run_at` first except
    /// for the slots reserved by [`ClaimRequest::oldest`], and leases them.
    ///
    /// The lease is how long a silent worker keeps the job, not how long the job
    /// may run: a short lease renewed by heartbeats lets a crashed worker's jobs be
    /// retried within seconds, while `timeout_secs` still bounds the run.
    fn claim_with<'a>(
        &'a self,
        request: ClaimRequest<'a>,
    ) -> impl Future<Output = Result<Claimed>> + Send + 'a;

    /// [`JobStore::claim_with`] for any kind, strictly by priority.
    fn claim<'a>(
        &'a self,
        queue: &'a str,
        worker_id: &'a str,
        limit: u32,
        lease_for: Duration,
    ) -> impl Future<Output = Result<Vec<Job>>> + Send + 'a {
        async move {
            let claimed = self
                .claim_with(ClaimRequest {
                    queue,
                    worker_id,
                    kinds: None,
                    limit,
                    oldest: 0,
                    lease_for,
                })
                .await?;
            Ok(claimed.jobs)
        }
    }

    /// Renews the lease to expire `lease_for` from now.
    fn heartbeat(
        &self,
        lease: Lease,
        lease_for: Duration,
    ) -> impl Future<Output = Result<Heartbeat>> + Send;

    /// Records that the worker stopped the attempt because of a cancel request.
    fn finish_cancelled(&self, lease: Lease) -> impl Future<Output = Result<()>> + Send;

    fn complete(&self, lease: Lease) -> impl Future<Output = Result<()>> + Send;

    fn fail(
        &self,
        lease: Lease,
        error: &str,
        outcome: FailureOutcome,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Cancels a job that has not succeeded. A running one is stopped by its worker at the
    /// next heartbeat; a dead one leaves the dead list.
    fn cancel(&self, id: Uuid) -> impl Future<Output = Result<Job>> + Send;

    /// Moves a dead job back to `available` with a fresh attempt budget.
    fn requeue_dead(&self, id: Uuid) -> impl Future<Output = Result<Job>> + Send;

    /// Counts the jobs of one group by state.
    fn group_stats(
        &self,
        queue: &str,
        group: &str,
    ) -> impl Future<Output = Result<GroupStats>> + Send;

    /// [`JobStore::cancel`] for every job of a group, a bounded number per call.
    fn cancel_group(
        &self,
        queue: &str,
        group: &str,
    ) -> impl Future<Output = Result<GroupChange>> + Send;

    /// [`JobStore::requeue_dead`] for every dead job of a group, a bounded number per
    /// call.
    fn retry_group(
        &self,
        queue: &str,
        group: &str,
    ) -> impl Future<Output = Result<GroupChange>> + Send;

    /// Stops claims of a queue, a kind or a group. Running jobs go on.
    fn pause(&self, queue: &str, target: &PauseTarget) -> impl Future<Output = Result<()>> + Send;

    fn resume(&self, queue: &str, target: &PauseTarget) -> impl Future<Output = Result<()>> + Send;

    /// Housekeeping for pauses: moves up to `limit` jobs of paused groups out of the way
    /// of claims, and jobs of resumed groups back. Pauses hold without it; it only keeps
    /// claims fast. Returns how many jobs moved.
    fn settle_pauses(&self, limit: u32) -> impl Future<Output = Result<u64>> + Send;

    /// Creates or replaces the limits of a kind, and returns them with defaults filled
    /// in.
    fn set_kind_limit(
        &self,
        queue: &str,
        limit: KindLimit,
    ) -> impl Future<Output = Result<KindLimit>> + Send;

    fn clear_kind_limit(&self, queue: &str, kind: &str) -> impl Future<Output = Result<()>> + Send;

    fn controls(&self, queue: &str) -> impl Future<Output = Result<QueueControls>> + Send;

    /// Takes back up to `limit` running jobs whose lease expired (crashed or stuck
    /// workers) and retries or buries them according to `policy`.
    fn reap_expired(
        &self,
        policy: &RetryPolicy,
        limit: u32,
    ) -> impl Future<Output = Result<u64>> + Send;

    /// Deletes succeeded and cancelled jobs that finished more than `older_than`
    /// ago by the store's clock, at most `limit` per call. Dead jobs are kept: see
    /// [`JobStore::purge_dead`].
    fn purge_finished(
        &self,
        older_than: Duration,
        limit: u32,
    ) -> impl Future<Output = Result<u64>> + Send;

    /// Deletes dead jobs that died more than `older_than` ago, at most `limit` per
    /// call. Separate from [`JobStore::purge_finished`] because a dead job is work
    /// that never happened: it is kept until an operator has had time to look.
    fn purge_dead(
        &self,
        older_than: Duration,
        limit: u32,
    ) -> impl Future<Output = Result<u64>> + Send;

    /// Full counts including finished jobs. Cost grows with retained rows: serve it
    /// on request, do not poll it.
    fn stats(&self, queue: &str) -> impl Future<Output = Result<QueueStats>> + Send;

    /// Live counts only, cheap enough to export every second.
    fn gauges(&self, queue: &str) -> impl Future<Output = Result<QueueGauges>> + Send;

    /// Records that a worker is running and which kinds it takes. Repeated every
    /// [`WorkerSession::ANNOUNCE_EVERY`]; a session silent for
    /// [`WorkerSession::LIVE_FOR`] stops counting.
    fn announce_worker(&self, session: &WorkerSession) -> impl Future<Output = Result<()>> + Send;

    /// Removes a session: its worker takes no more jobs.
    fn forget_worker(&self, session_id: Uuid) -> impl Future<Output = Result<()>> + Send;

    /// Deletes sessions silent for longer than `silent_for` (crashed workers).
    fn purge_workers(&self, silent_for: Duration) -> impl Future<Output = Result<u64>> + Send;

    /// Ready jobs in `queue` whose kind no live worker takes. Reads every ready job,
    /// so export it less often than [`JobStore::gauges`].
    fn unclaimed(&self, queue: &str) -> impl Future<Output = Result<i64>> + Send;

    fn upsert_schedule(
        &self,
        schedule: NewCronSchedule,
    ) -> impl Future<Output = Result<CronSchedule>> + Send;

    fn list_schedules(&self) -> impl Future<Output = Result<Vec<CronSchedule>>> + Send;

    fn get_schedule(&self, name: &str) -> impl Future<Output = Result<CronSchedule>> + Send;

    fn delete_schedule(&self, name: &str) -> impl Future<Output = Result<()>> + Send;

    /// Enqueues one job for every due schedule and advances it. Returns the number of
    /// jobs created.
    fn enqueue_due_cron(&self, limit: u32) -> impl Future<Output = Result<u64>> + Send;

    /// Cheap liveness check of the backing store, for readiness probes.
    fn ping(&self) -> impl Future<Output = Result<()>> + Send;
}
