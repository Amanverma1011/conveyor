use std::time::Duration;

use chrono::{DateTime, Utc};
use conveyor_core::{
    CoreError, CronSchedule, EnqueueOutcome, FailureKind, FailureOutcome, Job, JobState, JobStore,
    Lease, ListFilter, NewCronSchedule, NewJob, QueueStats, Result, RetryPolicy, decide_failure,
    next_fire_after, validate_queue_name,
};
use sqlx::{Acquire, PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::listener::NOTIFY_CHANNEL;
use crate::rows::{InsertedRow, JobRow, ScheduleRow, into_jobs};

/// Longest error message stored per attempt. Handlers can return huge errors (a
/// whole HTTP body); the row should not grow without bound.
const MAX_ERROR_BYTES: usize = 4096;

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

fn db(error: sqlx::Error) -> CoreError {
    CoreError::Store(Box::new(error))
}

fn secs(duration: Duration) -> f64 {
    duration.as_secs_f64()
}

/// Makes a handler error storable: drops NUL characters, which Postgres `text`
/// rejects (an echoed binary body would otherwise block recording the failure),
/// and cuts the result to at most `MAX_ERROR_BYTES` without splitting a character.
fn sanitize_error(message: &str) -> String {
    let mut clean: String = message.chars().filter(|&c| c != '\0').collect();
    if clean.len() > MAX_ERROR_BYTES {
        let mut end = MAX_ERROR_BYTES;
        while !clean.is_char_boundary(end) {
            end -= 1;
        }
        clean.truncate(end);
    }
    clean
}

/// The database clock. Inside a transaction `now()` is the transaction's start
/// time, so every statement in it agrees.
async fn db_now(tx: &mut Transaction<'_, Postgres>) -> Result<DateTime<Utc>> {
    sqlx::query_scalar("select now()")
        .fetch_one(&mut **tx)
        .await
        .map_err(db)
}

/// NOTIFY is transactional: it is delivered only if the transaction commits, so a
/// worker can never be woken for a job that was rolled back.
async fn notify(tx: &mut Transaction<'_, Postgres>, queue: &str) -> Result<()> {
    sqlx::query("select pg_notify($1, $2)")
        .bind(NOTIFY_CHANNEL)
        .bind(queue)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

/// Inserts `job` unless its idempotency key is taken. Returns the job and whether
/// it is ready to run now.
async fn insert_job(
    tx: &mut Transaction<'_, Postgres>,
    job: &NewJob,
) -> Result<Option<(Job, bool)>> {
    let row: Option<InsertedRow> = sqlx::query_as(
        r"
        insert into jobs (id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at, idempotency_key)
        values ($1, $2, $3, $4, $5, $6, $7, coalesce($8, now() + make_interval(secs => $10::float8), now()), $9)
        on conflict (queue, idempotency_key) where idempotency_key is not null do nothing
        returning *, run_at <= now() as ready
        ",
    )
    .bind(Uuid::new_v4())
    .bind(&job.queue)
    .bind(&job.kind)
    .bind(&job.payload)
    .bind(job.priority)
    .bind(job.max_attempts)
    .bind(job.timeout_secs)
    .bind(job.run_at)
    .bind(&job.idempotency_key)
    .bind(job.delay.map(secs))
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?;
    row.map(|row| Ok((Job::try_from(row.job)?, row.ready)))
        .transpose()
}

/// Enqueues the job for one due tick and advances the schedule. Returns whether a
/// job was created.
async fn fire_schedule(
    tx: &mut Transaction<'_, Postgres>,
    schedule: &ScheduleRow,
    now: DateTime<Utc>,
) -> Result<bool> {
    // Two guards against double fires: the row lock taken by the caller, and an
    // idempotency key derived from the tick, in case a tick is ever retried.
    let tick = schedule.next_run_at;
    let job = NewJob::new(&schedule.queue, &schedule.kind, schedule.payload.clone())
        .idempotency_key(format!("cron:{}:{}", schedule.name, tick.timestamp()));
    let fired = insert_job(tx, &job).await?.is_some();
    if fired {
        notify(tx, &schedule.queue).await?;
    }
    // Missed ticks (all replicas down for an hour) fire once, not 60 times.
    let next = next_fire_after(&schedule.cron, tick.max(now))?;
    sqlx::query(
        "update cron_schedules set next_run_at = $2, last_enqueued_at = now() where name = $1",
    )
    .bind(&schedule.name)
    .bind(next)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    Ok(fired)
}

impl JobStore for PgJobStore {
    async fn enqueue(&self, job: NewJob) -> Result<EnqueueOutcome> {
        job.validate()?;
        let mut tx = self.pool.begin().await.map_err(db)?;

        if let Some((created, ready)) = insert_job(&mut tx, &job).await? {
            if ready {
                notify(&mut tx, &created.queue).await?;
            }
            tx.commit().await.map_err(db)?;
            return Ok(EnqueueOutcome::Created(created));
        }

        // The insert hit the idempotency index. If a concurrent insert of the same
        // key was in flight, Postgres made us wait for it to commit, so the winner
        // is visible to this next statement.
        let existing: Option<JobRow> =
            sqlx::query_as("select * from jobs where queue = $1 and idempotency_key = $2")
                .bind(&job.queue)
                .bind(&job.idempotency_key)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        tx.commit().await.map_err(db)?;
        match existing {
            Some(row) => Ok(EnqueueOutcome::Duplicate(row.try_into()?)),
            None => Err(CoreError::Conflict(
                "idempotency key is in use but its job disappeared; retry the request".into(),
            )),
        }
    }

    async fn enqueue_many(&self, jobs: Vec<NewJob>) -> Result<u64> {
        if jobs.is_empty() {
            return Ok(0);
        }
        for job in &jobs {
            job.validate()?;
            if job.idempotency_key.is_some() {
                return Err(CoreError::validation(
                    "enqueue_many does not take idempotency keys",
                ));
            }
        }
        let ids: Vec<Uuid> = jobs.iter().map(|_| Uuid::new_v4()).collect();
        let queues: Vec<&str> = jobs.iter().map(|j| j.queue.as_str()).collect();
        let kinds: Vec<&str> = jobs.iter().map(|j| j.kind.as_str()).collect();
        let payloads: Vec<&serde_json::Value> = jobs.iter().map(|j| &j.payload).collect();
        let priorities: Vec<i16> = jobs.iter().map(|j| j.priority).collect();
        let max_attempts: Vec<i32> = jobs.iter().map(|j| j.max_attempts).collect();
        let timeouts: Vec<i32> = jobs.iter().map(|j| j.timeout_secs).collect();
        let run_ats: Vec<Option<DateTime<Utc>>> = jobs.iter().map(|j| j.run_at).collect();
        let delays: Vec<Option<f64>> = jobs.iter().map(|j| j.delay.map(secs)).collect();

        let mut tx = self.pool.begin().await.map_err(db)?;
        // One round trip for the whole batch: arrays are unnested server-side. The
        // database clock decides which queues have a job ready now.
        let (inserted, wake): (i64, Vec<String>) = sqlx::query_as(
            r"
            with inserted as (
                insert into jobs (id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at)
                select id, queue, kind, payload, priority, max_attempts, timeout_secs,
                       coalesce(run_at, now() + make_interval(secs => delay), now())
                from unnest($1::uuid[], $2::text[], $3::text[], $4::jsonb[], $5::int2[], $6::int4[], $7::int4[], $8::timestamptz[], $9::float8[])
                     as t(id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at, delay)
                returning queue, run_at
            )
            select count(*), coalesce(array_agg(distinct queue) filter (where run_at <= now()), '{}')
            from inserted
            ",
        )
        .bind(&ids)
        .bind(&queues)
        .bind(&kinds)
        .bind(&payloads)
        .bind(&priorities)
        .bind(&max_attempts)
        .bind(&timeouts)
        .bind(&run_ats)
        .bind(&delays)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        for queue in &wake {
            notify(&mut tx, queue).await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(inserted as u64)
    }

    async fn get(&self, id: Uuid) -> Result<Job> {
        let row: Option<JobRow> = sqlx::query_as("select * from jobs where id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db)?;
        row.ok_or(CoreError::NotFound)?.try_into()
    }

    async fn list(&self, filter: ListFilter) -> Result<Vec<Job>> {
        if let Some(queue) = &filter.queue {
            validate_queue_name(queue)?;
        }
        // Keyset pagination: "older than the cursor row" stays fast on page 1000,
        // where OFFSET would scan and throw away every earlier row.
        let rows: Vec<JobRow> = sqlx::query_as(
            r"
            select * from jobs
            where ($1::text is null or queue = $1)
              and ($2::text is null or state = $2)
              and ($3::uuid is null or (created_at, id) < (select created_at, id from jobs where id = $3))
            order by created_at desc, id desc
            limit $4
            ",
        )
        .bind(&filter.queue)
        .bind(filter.state.map(JobState::as_str))
        .bind(filter.before)
        .bind(i64::from(filter.effective_limit()))
        .fetch_all(&self.pool)
        .await
        .map_err(db)?;
        into_jobs(rows)
    }

    async fn claim(&self, queue: &str, worker_id: &str, limit: u32) -> Result<Vec<Job>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        // SKIP LOCKED: concurrent claimers skip rows another transaction has locked
        // instead of queueing behind it, so N workers take N different batches in
        // parallel. The new lease token fences this attempt.
        let rows: Vec<JobRow> = sqlx::query_as(
            r"
            with next as (
                select id from jobs
                where queue = $1 and state = 'available' and run_at <= now()
                order by priority desc, run_at, id
                limit $2
                for update skip locked
            )
            update jobs j
               set state = 'running',
                   attempt = j.attempt + 1,
                   lease_token = gen_random_uuid(),
                   lease_expires_at = now() + make_interval(secs => j.timeout_secs),
                   locked_by = $3,
                   started_at = now()
              from next
             where j.id = next.id
            returning j.*
            ",
        )
        .bind(queue)
        .bind(i64::from(limit))
        .bind(worker_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db)?;
        let mut jobs = into_jobs(rows)?;
        // UPDATE ... RETURNING does not keep the CTE's order.
        jobs.sort_by(|a, b| b.priority.cmp(&a.priority).then(a.run_at.cmp(&b.run_at)));
        Ok(jobs)
    }

    async fn heartbeat(&self, lease: Lease) -> Result<()> {
        let updated = sqlx::query(
            r"
            update jobs set lease_expires_at = now() + make_interval(secs => timeout_secs)
            where id = $1 and lease_token = $2 and state = 'running'
            ",
        )
        .bind(lease.job_id)
        .bind(lease.token)
        .execute(&self.pool)
        .await
        .map_err(db)?
        .rows_affected();
        if updated == 1 {
            Ok(())
        } else {
            Err(CoreError::LeaseLost)
        }
    }

    async fn complete(&self, lease: Lease) -> Result<()> {
        let updated = sqlx::query(
            r"
            update jobs
               set state = 'succeeded', finished_at = now(),
                   lease_token = null, lease_expires_at = null, locked_by = null
             where id = $1 and lease_token = $2 and state = 'running'
            ",
        )
        .bind(lease.job_id)
        .bind(lease.token)
        .execute(&self.pool)
        .await
        .map_err(db)?
        .rows_affected();
        if updated == 1 {
            Ok(())
        } else {
            Err(CoreError::LeaseLost)
        }
    }

    async fn fail(&self, lease: Lease, error: &str, outcome: FailureOutcome) -> Result<()> {
        let (state, retry_in_secs) = match outcome {
            FailureOutcome::RetryAfter(delay) => (JobState::Available, Some(secs(delay))),
            FailureOutcome::Dead => (JobState::Dead, None),
        };
        let updated = sqlx::query(
            r"
            update jobs
               set state = $3,
                   run_at = case when $4::float8 is null then run_at else now() + make_interval(secs => $4) end,
                   finished_at = case when $3 = 'dead' then now() end,
                   last_error = $5,
                   lease_token = null, lease_expires_at = null, locked_by = null
             where id = $1 and lease_token = $2 and state = 'running'
            ",
        )
        .bind(lease.job_id)
        .bind(lease.token)
        .bind(state.as_str())
        .bind(retry_in_secs)
        .bind(sanitize_error(error))
        .execute(&self.pool)
        .await
        .map_err(db)?
        .rows_affected();
        if updated == 1 {
            Ok(())
        } else {
            Err(CoreError::LeaseLost)
        }
    }

    async fn cancel(&self, id: Uuid) -> Result<Job> {
        let row: Option<JobRow> = sqlx::query_as(
            r"
            update jobs set state = 'cancelled', finished_at = now()
            where id = $1 and state = 'available'
            returning *
            ",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db)?;
        if let Some(row) = row {
            return row.try_into();
        }
        let job = self.get(id).await?;
        Err(CoreError::Conflict(format!(
            "cannot cancel a job that is {}",
            job.state
        )))
    }

    async fn requeue_dead(&self, id: Uuid) -> Result<Job> {
        let mut tx = self.pool.begin().await.map_err(db)?;
        let row: Option<JobRow> = sqlx::query_as(
            r"
            update jobs set state = 'available', attempt = 0, run_at = now(), finished_at = null
            where id = $1 and state = 'dead'
            returning *
            ",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        let Some(row) = row else {
            drop(tx);
            let job = self.get(id).await?;
            return Err(CoreError::Conflict(format!(
                "only dead jobs can be requeued; this one is {}",
                job.state
            )));
        };
        let job = Job::try_from(row)?;
        notify(&mut tx, &job.queue).await?;
        tx.commit().await.map_err(db)?;
        Ok(job)
    }

    async fn reap_expired(&self, policy: &RetryPolicy, limit: u32) -> Result<u64> {
        let mut tx = self.pool.begin().await.map_err(db)?;
        // Lock the expired rows so two reapers (one per API replica) never process
        // the same job. A worker that comes back late is fenced by the cleared token.
        let expired: Vec<(Uuid, i32, i32)> = sqlx::query_as(
            r"
            select id, attempt, max_attempts from jobs
            where state = 'running' and lease_expires_at < now()
            order by lease_expires_at
            limit $1
            for update skip locked
            ",
        )
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        if expired.is_empty() {
            return Ok(0);
        }

        let mut ids = Vec::with_capacity(expired.len());
        let mut states = Vec::with_capacity(expired.len());
        let mut delays = Vec::with_capacity(expired.len());
        for (id, attempt, max_attempts) in expired {
            let outcome = decide_failure(
                attempt,
                max_attempts,
                FailureKind::Retryable,
                policy,
                rand::random(),
            );
            ids.push(id);
            match outcome {
                FailureOutcome::RetryAfter(delay) => {
                    states.push(JobState::Available.as_str());
                    delays.push(Some(secs(delay)));
                }
                FailureOutcome::Dead => {
                    states.push(JobState::Dead.as_str());
                    delays.push(None);
                }
            }
        }

        let reaped = sqlx::query(
            r"
            update jobs j
               set state = u.state,
                   run_at = case when u.delay is null then j.run_at else now() + make_interval(secs => u.delay) end,
                   finished_at = case when u.state = 'dead' then now() end,
                   last_error = 'lease expired: the worker crashed, was killed or stopped heartbeating',
                   lease_token = null, lease_expires_at = null, locked_by = null
              from unnest($1::uuid[], $2::text[], $3::float8[]) as u(id, state, delay)
             where j.id = u.id
            ",
        )
        .bind(&ids)
        .bind(&states)
        .bind(&delays)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(reaped)
    }

    async fn purge_finished(&self, older_than: Duration, limit: u32) -> Result<u64> {
        // Batched so one purge never holds a huge lock set or bloats WAL in one go.
        let deleted = sqlx::query(
            r"
            delete from jobs where id in (
                select id from jobs
                where state in ('succeeded', 'dead', 'cancelled')
                  and finished_at < now() - make_interval(secs => $1)
                order by finished_at
                limit $2
                for update skip locked
            )
            ",
        )
        .bind(secs(older_than))
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await
        .map_err(db)?
        .rows_affected();
        Ok(deleted)
    }

    async fn stats(&self, queue: &str) -> Result<QueueStats> {
        validate_queue_name(queue)?;
        let row: (i64, i64, i64, i64, i64, i64, Option<f64>) = sqlx::query_as(
            r"
            select
                count(*) filter (where state = 'available' and run_at <= now()),
                count(*) filter (where state = 'available' and run_at > now()),
                count(*) filter (where state = 'running'),
                count(*) filter (where state = 'succeeded'),
                count(*) filter (where state = 'dead'),
                count(*) filter (where state = 'cancelled'),
                extract(epoch from now() - min(run_at) filter (where state = 'available' and run_at <= now()))::float8
            from jobs where queue = $1
            ",
        )
        .bind(queue)
        .fetch_one(&self.pool)
        .await
        .map_err(db)?;
        Ok(QueueStats {
            queue: queue.to_owned(),
            ready: row.0,
            scheduled: row.1,
            running: row.2,
            succeeded: row.3,
            dead: row.4,
            cancelled: row.5,
            oldest_ready_age_secs: row.6,
        })
    }

    async fn upsert_schedule(&self, schedule: NewCronSchedule) -> Result<CronSchedule> {
        let expr = schedule.validate()?;
        let mut tx = self.pool.begin().await.map_err(db)?;
        let next_run_at = next_fire_after(&expr, db_now(&mut tx).await?)?;
        let row: ScheduleRow = sqlx::query_as(
            r"
            insert into cron_schedules (name, queue, kind, payload, cron, cron_source, enabled, next_run_at)
            values ($1, $2, $3, $4, $5, $8, $6, $7)
            on conflict (name) do update
               set queue = excluded.queue, kind = excluded.kind, payload = excluded.payload,
                   cron = excluded.cron, cron_source = excluded.cron_source, enabled = excluded.enabled,
                   -- an unchanged re-save (deploy scripts) keeps a due tick due
                   next_run_at = case
                       when cron_schedules.cron = excluded.cron and cron_schedules.enabled = excluded.enabled
                       then cron_schedules.next_run_at
                       else excluded.next_run_at
                   end,
                   updated_at = now()
            returning name, queue, kind, payload, cron, cron_source, enabled, next_run_at, last_enqueued_at
            ",
        )
        .bind(&schedule.name)
        .bind(&schedule.queue)
        .bind(&schedule.kind)
        .bind(&schedule.payload)
        .bind(&expr)
        .bind(schedule.enabled)
        .bind(next_run_at)
        .bind(schedule.cron.trim())
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.into())
    }

    async fn list_schedules(&self) -> Result<Vec<CronSchedule>> {
        let rows: Vec<ScheduleRow> = sqlx::query_as(
            "select name, queue, kind, payload, cron, cron_source, enabled, next_run_at, last_enqueued_at from cron_schedules order by name",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db)?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn delete_schedule(&self, name: &str) -> Result<()> {
        let deleted = sqlx::query("delete from cron_schedules where name = $1")
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(db)?
            .rows_affected();
        if deleted == 1 {
            Ok(())
        } else {
            Err(CoreError::NotFound)
        }
    }

    async fn enqueue_due_cron(&self, limit: u32) -> Result<u64> {
        let mut tx = self.pool.begin().await.map_err(db)?;
        let due: Vec<ScheduleRow> = sqlx::query_as(
            r"
            select name, queue, kind, payload, cron, cron_source, enabled, next_run_at, last_enqueued_at
            from cron_schedules
            where enabled and next_run_at <= now()
            order by next_run_at
            limit $1
            for update skip locked
            ",
        )
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;

        let now = db_now(&mut tx).await?;
        let mut created = 0;
        for schedule in due {
            // each schedule runs in its own savepoint: one that cannot fire (a row
            // this release cannot parse, say) is rolled back and the rest still fire.
            let mut savepoint = tx.begin().await.map_err(db)?;
            match fire_schedule(&mut savepoint, &schedule, now).await {
                Ok(fired) => {
                    savepoint.commit().await.map_err(db)?;
                    created += u64::from(fired);
                }
                Err(error) => {
                    savepoint.rollback().await.map_err(db)?;
                    tracing::error!(schedule = %schedule.name, %error, "cron schedule could not fire; skipping it");
                }
            }
        }
        tx.commit().await.map_err(db)?;
        Ok(created)
    }

    async fn ping(&self) -> Result<()> {
        sqlx::query("select 1")
            .execute(&self.pool)
            .await
            .map_err(db)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::sanitize_error;

    #[test]
    fn truncation_respects_char_boundaries() {
        let message = "é".repeat(5000);
        let cut = sanitize_error(&message);
        assert!(cut.len() <= super::MAX_ERROR_BYTES);
        assert!(cut.chars().all(|c| c == 'é'));
    }

    #[test]
    fn nul_characters_are_dropped() {
        assert_eq!(sanitize_error("bad\0body\0"), "badbody");
    }
}
