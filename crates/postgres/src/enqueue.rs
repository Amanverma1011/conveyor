//! Enqueueing jobs, one at a time or in bulk.

use conveyor_core::{CoreError, EnqueueOutcome, Job, NewJob, Result};
use sqlx::{PgPool, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::rows::{InsertedRow, JobRow, job_columns};
use crate::store::{db, notify, secs};

/// A new job id. Version 7 ids start with a millisecond timestamp, so new rows
/// land at the right edge of the primary key index instead of on random pages.
/// The timestamp comes from the application clock but only orders the index; no
/// decision is made from it (scheduling uses the database's `now()`).
pub(crate) fn job_id() -> Uuid {
    Uuid::now_v7()
}

/// Inserts `job` unless its idempotency key is taken. Returns the job and whether
/// it is ready to run now.
pub(crate) async fn insert_job(
    tx: &mut Transaction<'_, Postgres>,
    job: &NewJob,
) -> Result<Option<(Job, bool)>> {
    let row: Option<InsertedRow> = sqlx::query_as(
        concat!(r"
        --sql insert job
        insert into jobs (id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at, idempotency_key, request_fingerprint, group_key)
        values ($1, $2, $3, $4, $5, $6, $7, coalesce($8, now() + make_interval(secs => $10::float8), now()), $9, $11, $12)
        on conflict (queue, idempotency_key) where idempotency_key is not null do nothing
        returning ", job_columns!(), r", run_at <= now() as ready
        "),
    )
    .bind(job_id())
    .bind(&job.queue)
    .bind(&job.kind)
    .bind(&job.payload)
    .bind(job.priority)
    .bind(job.max_attempts)
    .bind(job.timeout_secs)
    .bind(job.run_at)
    .bind(&job.idempotency_key)
    .bind(job.delay.map(secs))
    .bind(stored_fingerprint(job))
    .bind(&job.group_key)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?;
    row.map(|row| Ok((Job::try_from(row.job)?, row.ready)))
        .transpose()
}

/// Only requests with an idempotency key are ever compared.
pub(crate) fn stored_fingerprint(job: &NewJob) -> Option<String> {
    job.idempotency_key.as_ref().map(|_| job.fingerprint())
}

pub(crate) async fn enqueue(pool: &PgPool, job: NewJob) -> Result<EnqueueOutcome> {
    let mut tx = pool.begin().await.map_err(db)?;
    let outcome = enqueue_in(&mut tx, &job).await?;
    tx.commit().await.map_err(db)?;
    Ok(outcome)
}

/// Enqueues `job` in the caller's transaction, with the same validation and
/// idempotency rules as [`conveyor_core::JobStore::enqueue`]. The job exists, and
/// workers are woken, only if the transaction commits: this is how a service that
/// shares the database makes a business write and its job atomic.
///
/// A service with a database of its own cannot use this; it must enqueue over HTTP
/// with an idempotency key and retry until it gets an answer.
pub async fn enqueue_in(
    tx: &mut Transaction<'_, Postgres>,
    job: &NewJob,
) -> Result<EnqueueOutcome> {
    job.validate()?;
    if let Some((created, ready)) = insert_job(tx, job).await? {
        if ready {
            notify(tx, &created.queue).await?;
        }
        return Ok(EnqueueOutcome::Created(created));
    }

    // the insert hit the idempotency index. If a concurrent insert of the same
    // key was in flight, Postgres made us wait for it to commit, so the winner
    // is visible to this next statement.
    let existing: Option<JobRow> = sqlx::query_as(concat!(
        "select ",
        job_columns!(),
        " from jobs where queue = $1 and idempotency_key = $2"
    ))
    .bind(&job.queue)
    .bind(&job.idempotency_key)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?;
    match existing {
        Some(row) => duplicate(job, row),
        None => Err(CoreError::Conflict(
            "idempotency key is in use but its job disappeared; retry the request".into(),
        )),
    }
}

/// The original job, if `job` really is a repeat of the request that made it. Rows
/// from before migration 0005 have no fingerprint and match any request.
pub(crate) fn duplicate(job: &NewJob, row: JobRow) -> Result<EnqueueOutcome> {
    let same = row
        .request_fingerprint
        .as_ref()
        .is_none_or(|stored| *stored == job.fingerprint());
    if same {
        Ok(EnqueueOutcome::Duplicate(row.try_into()?))
    } else {
        Err(CoreError::Conflict(format!(
            "idempotency key `{}` was already used in queue `{}` for a different request",
            job.idempotency_key.as_deref().unwrap_or_default(),
            job.queue
        )))
    }
}

pub(crate) async fn enqueue_many(pool: &PgPool, jobs: Vec<NewJob>) -> Result<u64> {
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
    let ids: Vec<Uuid> = jobs.iter().map(|_| job_id()).collect();
    let queues: Vec<&str> = jobs.iter().map(|j| j.queue.as_str()).collect();
    let kinds: Vec<&str> = jobs.iter().map(|j| j.kind.as_str()).collect();
    let payloads: Vec<&serde_json::Value> = jobs.iter().map(|j| &j.payload).collect();
    let priorities: Vec<i16> = jobs.iter().map(|j| j.priority).collect();
    let max_attempts: Vec<i32> = jobs.iter().map(|j| j.max_attempts).collect();
    let timeouts: Vec<i32> = jobs.iter().map(|j| j.timeout_secs).collect();
    let run_ats: Vec<Option<OffsetDateTime>> = jobs.iter().map(|j| j.run_at).collect();
    let groups: Vec<Option<&str>> = jobs.iter().map(|j| j.group_key.as_deref()).collect();
    let delays: Vec<Option<f64>> = jobs.iter().map(|j| j.delay.map(secs)).collect();

    let mut tx = pool.begin().await.map_err(db)?;
    // one round trip for the whole batch: arrays are unnested server-side. The
    // database clock decides which queues have a job ready now.
    let (inserted, wake): (i64, Vec<String>) = sqlx::query_as(
        r"
        --sql enqueue many
        with inserted as (
            insert into jobs (id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at, group_key)
            select id, queue, kind, payload, priority, max_attempts, timeout_secs,
                   coalesce(run_at, now() + make_interval(secs => delay), now()), group_key
            from unnest($1::uuid[], $2::text[], $3::text[], $4::jsonb[], $5::int2[], $6::int4[], $7::int4[], $8::timestamptz[], $9::float8[], $10::text[])
                 as t(id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at, delay, group_key)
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
    .bind(&groups)
    .fetch_one(&mut *tx)
    .await
    .map_err(db)?;
    for queue in &wake {
        notify(&mut tx, queue).await?;
    }
    tx.commit().await.map_err(db)?;
    Ok(inserted.unsigned_abs())
}
