//! Batch enqueue: many jobs, each with its own idempotency key, all or none.

use std::collections::{BTreeSet, HashMap};

use conveyor_core::{CoreError, EnqueueOutcome, Job, NewJob, Result, limits};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::enqueue::{duplicate, job_id, stored_fingerprint};
use crate::rows::{InsertedRow, JobRow, job_columns};
use crate::store::{db, notify, secs};

pub(crate) async fn enqueue_batch(pool: &PgPool, jobs: &[NewJob]) -> Result<Vec<EnqueueOutcome>> {
    if jobs.is_empty() || jobs.len() > limits::MAX_BATCH {
        return Err(CoreError::validation(format!(
            "a batch must have 1..={} jobs",
            limits::MAX_BATCH
        )));
    }
    for (index, job) in jobs.iter().enumerate() {
        job.validate().map_err(|error| at(index, error))?;
    }
    let ids: Vec<Uuid> = jobs.iter().map(|_| job_id()).collect();
    let mut tx = pool.begin().await.map_err(db)?;
    let mut created = insert(&mut tx, &ids, jobs).await?;

    let taken: Vec<&NewJob> = jobs
        .iter()
        .zip(&ids)
        .filter(|(_, id)| !created.contains_key(id))
        .map(|(job, _)| job)
        .collect();
    let existing = find_existing(&mut tx, &taken).await?;

    let mut outcomes = Vec::with_capacity(jobs.len());
    for (index, (job, id)) in jobs.iter().zip(&ids).enumerate() {
        let outcome = if let Some(new) = created.remove(id) {
            EnqueueOutcome::Created(new)
        } else {
            let row = find(&existing, job).ok_or_else(|| {
                CoreError::Conflict(format!(
                    "jobs[{index}]: its idempotency key is in use but that job disappeared; retry the request"
                ))
            })?;
            duplicate(job, row).map_err(|error| at(index, error))?
        };
        outcomes.push(outcome);
    }
    tx.commit().await.map_err(db)?;
    Ok(outcomes)
}

/// Names the job a validation or conflict error is about.
fn at(index: usize, error: CoreError) -> CoreError {
    match error {
        CoreError::Validation(message) => {
            CoreError::Validation(format!("jobs[{index}]: {message}"))
        }
        CoreError::Conflict(message) => CoreError::Conflict(format!("jobs[{index}]: {message}")),
        other => other,
    }
}

/// Inserts every job whose key is free and wakes the queues that have work now.
async fn insert(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[Uuid],
    jobs: &[NewJob],
) -> Result<HashMap<Uuid, Job>> {
    fn column<'a, T>(jobs: &'a [NewJob], pick: impl Fn(&'a NewJob) -> T) -> Vec<T> {
        jobs.iter().map(pick).collect()
    }
    // rows go in ordered by key: two batches that share keys then wait for each
    // other in the same order instead of deadlocking
    let rows: Vec<InsertedRow> = sqlx::query_as(
        concat!(r"
        --sql enqueue batch
        insert into jobs (id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at, idempotency_key, request_fingerprint, group_key)
        select id, queue, kind, payload, priority, max_attempts, timeout_secs,
               coalesce(run_at, now() + make_interval(secs => delay), now()), key, fingerprint, group_key
        from unnest($1::uuid[], $2::text[], $3::text[], $4::jsonb[], $5::int2[], $6::int4[], $7::int4[], $8::timestamptz[], $9::float8[], $10::text[], $11::text[], $12::text[])
             as t(id, queue, kind, payload, priority, max_attempts, timeout_secs, run_at, delay, key, fingerprint, group_key)
        order by queue, key, id
        on conflict (queue, idempotency_key) where idempotency_key is not null do nothing
        returning ", job_columns!(), r", run_at <= now() as ready
        "),
    )
    .bind(ids)
    .bind(column(jobs, |j| j.queue.as_str()))
    .bind(column(jobs, |j| j.kind.as_str()))
    .bind(column(jobs, |j| &j.payload))
    .bind(column(jobs, |j| j.priority))
    .bind(column(jobs, |j| j.max_attempts))
    .bind(column(jobs, |j| j.timeout_secs))
    .bind(column(jobs, |j| j.run_at))
    .bind(column(jobs, |j| j.delay.map(secs)))
    .bind(column(jobs, |j| j.idempotency_key.as_deref()))
    .bind(column(jobs, stored_fingerprint))
    .bind(column(jobs, |j| j.group_key.as_deref()))
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;

    let mut created = HashMap::with_capacity(rows.len());
    let mut wake = BTreeSet::new();
    for row in rows {
        let job = Job::try_from(row.job)?;
        if row.ready {
            wake.insert(job.queue.clone());
        }
        created.insert(job.id, job);
    }
    for queue in &wake {
        notify(tx, queue).await?;
    }
    Ok(created)
}

type Existing = HashMap<(String, String), JobRow>;

/// Loads the jobs that already own the keys of `taken`.
async fn find_existing(tx: &mut Transaction<'_, Postgres>, taken: &[&NewJob]) -> Result<Existing> {
    if taken.is_empty() {
        return Ok(Existing::new());
    }
    let queues: Vec<&str> = taken.iter().map(|j| j.queue.as_str()).collect();
    let keys: Vec<Option<&str>> = taken.iter().map(|j| j.idempotency_key.as_deref()).collect();
    let rows: Vec<JobRow> = sqlx::query_as(concat!(
        r"
        --sql find batch duplicates
        select ",
        job_columns!("j."),
        r" from jobs j
        join (select distinct queue, key from unnest($1::text[], $2::text[]) as t(queue, key)) t
          on j.queue = t.queue and j.idempotency_key = t.key
        "
    ))
    .bind(&queues)
    .bind(&keys)
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;
    Ok(rows
        .into_iter()
        .filter_map(|row| Some((row.key()?, row)))
        .collect())
}

/// Two jobs in one batch may share a key, so the row stays in the map.
fn find(existing: &Existing, job: &NewJob) -> Option<JobRow> {
    let key = job.idempotency_key.clone()?;
    existing.get(&(job.queue.clone(), key)).cloned()
}
