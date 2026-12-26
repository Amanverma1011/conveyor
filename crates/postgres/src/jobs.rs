//! Reading and administering jobs: lookup, listing, cancel, requeue, purge.

use std::time::Duration;

use conveyor_core::{CoreError, Job, ListFilter, Result, validate_queue_name};
use sqlx::{PgPool, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::rows::{JobRow, into_jobs, job_columns};
use crate::store::{db, notify, secs};

/// Deletes up to `limit` jobs in `states` that finished more than `older_than` ago.
/// Batched so one purge never holds a huge lock set or bloats WAL in one go.
pub(crate) async fn purge(
    pool: &PgPool,
    states: &[&str],
    older_than: Duration,
    limit: u32,
) -> Result<u64> {
    let deleted = sqlx::query(
        r"
        --sql purge finished jobs
        delete from jobs where id in (
            select id from jobs
            where state = any($1) and finished_at < now() - make_interval(secs => $2)
            order by finished_at
            limit $3
            for update skip locked
        )
        ",
    )
    .bind(states)
    .bind(secs(older_than))
    .bind(i64::from(limit))
    .execute(pool)
    .await
    .map_err(db)?
    .rows_affected();
    Ok(deleted)
}

pub(crate) async fn get(pool: &PgPool, id: Uuid) -> Result<Job> {
    let row: Option<JobRow> = sqlx::query_as(concat!(
        "select ",
        job_columns!(),
        " from jobs where id = $1"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    row.ok_or(CoreError::NotFound)?.try_into()
}

pub(crate) async fn list(pool: &PgPool, filter: ListFilter) -> Result<Vec<Job>> {
    if let Some(queue) = &filter.queue {
        validate_queue_name(queue)?;
    }
    // only the filters present go into the WHERE clause: `$1 is null or ...`
    // hides which index applies and defeats generic plans. Keyset pagination:
    // "older than the cursor" stays fast on page 1000, where OFFSET would
    // scan and throw away every earlier row.
    let mut query = QueryBuilder::<Postgres>::new(concat!(
        "--sql list jobs\nselect ",
        job_columns!(),
        " from jobs where true"
    ));
    if let Some(queue) = &filter.queue {
        query.push(" and queue = ").push_bind(queue);
    }
    if let Some(state) = filter.state {
        query.push(" and state = ").push_bind(state.as_str());
    }
    if let Some(before) = filter.before {
        query
            .push(" and (created_at, id) < (")
            .push_bind(before.created_at)
            .push(", ")
            .push_bind(before.id)
            .push(")");
    }
    query
        .push(" order by created_at desc, id desc limit ")
        .push_bind(i64::from(filter.effective_limit()));
    let rows: Vec<JobRow> = query.build_query_as().fetch_all(pool).await.map_err(db)?;
    into_jobs(rows)
}

pub(crate) async fn cancel(pool: &PgPool, id: Uuid) -> Result<Job> {
    let row: Option<JobRow> = sqlx::query_as(concat!(
        r"
        --sql cancel
        update jobs
           set state = case when state = 'available' then 'cancelled' else state end,
               finished_at = case when state = 'available' then now() end,
               cancel_requested_at = case
                   when state = 'running' then coalesce(cancel_requested_at, now())
               end
         where id = $1 and state in ('available', 'running')
        returning ",
        job_columns!(),
        r"
        "
    ))
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    if let Some(row) = row {
        return row.try_into();
    }
    let job = crate::jobs::get(pool, id).await?;
    Err(CoreError::Conflict(format!(
        "cannot cancel a job that is {}",
        job.state
    )))
}

pub(crate) async fn requeue_dead(pool: &PgPool, id: Uuid) -> Result<Job> {
    let mut tx = pool.begin().await.map_err(db)?;
    let row: Option<JobRow> = sqlx::query_as(concat!(
        r"
        --sql requeue dead
        update jobs set state = 'available', attempt = 0, run_at = now(), finished_at = null,
               cancel_requested_at = null
        where id = $1 and state = 'dead'
        returning ",
        job_columns!(),
        r"
        "
    ))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db)?;
    let Some(row) = row else {
        drop(tx);
        let job = crate::jobs::get(pool, id).await?;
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
