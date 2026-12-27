use std::time::Duration;

use conveyor_core::{
    Attempt, ClaimRequest, CoreError, CronSchedule, EnqueueOutcome, FailureOutcome, GroupChange,
    GroupStats, Heartbeat, Job, JobStore, Lease, ListFilter, NewCronSchedule, NewJob, QueueGauges,
    QueueStats, Result, RetryPolicy, WorkerSession,
};
use sqlx::{PgPool, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::listener::NOTIFY_CHANNEL;
use crate::{attempts, batch, claim, enqueue, groups, jobs, lease, presence, schedules};

#[derive(Clone)]
pub struct PgJobStore {
    pool: PgPool,
}

impl PgJobStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

pub(crate) fn db(error: sqlx::Error) -> CoreError {
    CoreError::Store(Box::new(error))
}

pub(crate) fn secs(duration: Duration) -> f64 {
    duration.as_secs_f64()
}

/// The database clock. Inside a transaction `now()` is the transaction's start
/// time, so every statement in it agrees.
pub(crate) async fn db_now(tx: &mut Transaction<'_, Postgres>) -> Result<OffsetDateTime> {
    sqlx::query_scalar("select now()")
        .fetch_one(&mut **tx)
        .await
        .map_err(db)
}

/// NOTIFY is transactional: it is delivered only if the transaction commits, so a
/// worker can never be woken for a job that was rolled back.
pub(crate) async fn notify(tx: &mut Transaction<'_, Postgres>, queue: &str) -> Result<()> {
    sqlx::query("select pg_notify($1, $2)")
        .bind(NOTIFY_CHANNEL)
        .bind(queue)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

// every method delegates to the module that owns that part of the schema
impl JobStore for PgJobStore {
    async fn enqueue(&self, job: NewJob) -> Result<EnqueueOutcome> {
        enqueue::enqueue(&self.pool, job).await
    }

    async fn enqueue_batch(&self, jobs: Vec<NewJob>) -> Result<Vec<EnqueueOutcome>> {
        batch::enqueue_batch(&self.pool, &jobs).await
    }

    async fn enqueue_many(&self, jobs: Vec<NewJob>) -> Result<u64> {
        enqueue::enqueue_many(&self.pool, jobs).await
    }

    async fn get(&self, id: Uuid) -> Result<Job> {
        jobs::get(&self.pool, id).await
    }

    async fn attempts(&self, id: Uuid) -> Result<Vec<Attempt>> {
        attempts::list(&self.pool, id).await
    }

    async fn list(&self, filter: ListFilter) -> Result<Vec<Job>> {
        jobs::list(&self.pool, filter).await
    }

    async fn claim_with<'a>(&'a self, request: ClaimRequest<'a>) -> Result<Vec<Job>> {
        claim::claim(&self.pool, &request).await
    }

    async fn heartbeat(&self, lease: Lease, lease_for: Duration) -> Result<Heartbeat> {
        lease::heartbeat(&self.pool, lease, lease_for).await
    }

    async fn finish_cancelled(&self, lease: Lease) -> Result<()> {
        lease::finish_cancelled(&self.pool, lease).await
    }

    async fn complete(&self, lease: Lease) -> Result<()> {
        lease::complete(&self.pool, lease).await
    }

    async fn fail(&self, lease: Lease, error: &str, outcome: FailureOutcome) -> Result<()> {
        lease::fail(&self.pool, lease, error, outcome).await
    }

    async fn cancel(&self, id: Uuid) -> Result<Job> {
        jobs::cancel(&self.pool, id).await
    }

    async fn requeue_dead(&self, id: Uuid) -> Result<Job> {
        jobs::requeue_dead(&self.pool, id).await
    }

    async fn group_stats(&self, queue: &str, group: &str) -> Result<GroupStats> {
        groups::stats(&self.pool, queue, group).await
    }

    async fn cancel_group(&self, queue: &str, group: &str) -> Result<GroupChange> {
        groups::cancel(&self.pool, queue, group).await
    }

    async fn retry_group(&self, queue: &str, group: &str) -> Result<GroupChange> {
        groups::retry(&self.pool, queue, group).await
    }

    async fn reap_expired(&self, policy: &RetryPolicy, limit: u32) -> Result<u64> {
        lease::reap_expired(&self.pool, policy, limit).await
    }

    async fn purge_finished(&self, older_than: Duration, limit: u32) -> Result<u64> {
        jobs::purge(&self.pool, &["succeeded", "cancelled"], older_than, limit).await
    }

    async fn purge_dead(&self, older_than: Duration, limit: u32) -> Result<u64> {
        jobs::purge(&self.pool, &["dead"], older_than, limit).await
    }

    async fn stats(&self, queue: &str) -> Result<QueueStats> {
        crate::stats::stats(&self.pool, queue).await
    }

    async fn gauges(&self, queue: &str) -> Result<QueueGauges> {
        crate::stats::gauges(&self.pool, queue).await
    }

    async fn announce_worker(&self, session: &WorkerSession) -> Result<()> {
        presence::announce(&self.pool, session).await
    }

    async fn forget_worker(&self, session_id: Uuid) -> Result<()> {
        presence::forget(&self.pool, session_id).await
    }

    async fn purge_workers(&self, silent_for: Duration) -> Result<u64> {
        presence::purge(&self.pool, silent_for).await
    }

    async fn unclaimed(&self, queue: &str) -> Result<i64> {
        presence::unclaimed(&self.pool, queue).await
    }

    async fn upsert_schedule(&self, schedule: NewCronSchedule) -> Result<CronSchedule> {
        schedules::upsert_schedule(&self.pool, schedule).await
    }

    async fn list_schedules(&self) -> Result<Vec<CronSchedule>> {
        schedules::list_schedules(&self.pool).await
    }

    async fn delete_schedule(&self, name: &str) -> Result<()> {
        schedules::delete_schedule(&self.pool, name).await
    }

    async fn enqueue_due_cron(&self, limit: u32) -> Result<u64> {
        schedules::enqueue_due_cron(&self.pool, limit).await
    }

    async fn ping(&self) -> Result<()> {
        sqlx::query("select 1")
            .execute(&self.pool)
            .await
            .map_err(db)?;
        Ok(())
    }
}
