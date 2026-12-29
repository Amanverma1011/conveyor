//! Reading and administering jobs: lookup, listing, cancel, requeue, purge.

use std::time::Duration;

use conveyor_core::{
    CoreError, Job, JobState, ListFilter, Result, validate_group_key, validate_queue_name,
};
use sqlx::{PgPool, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::rows::{JobRow, into_jobs, job_columns};
use crate::store::{db, notify, secs};

// The states are literals: with a parameter, a generic plan cannot tell that the partial
// index on finished jobs applies.
macro_rules! purge_sql {
    ($states:literal) => {
        concat!(
            r"
        --sql purge finished jobs
        delete from jobs where id in (
            select id from jobs
            where state in (",
            $states,
            r") and finished_at < now() - make_interval(secs => $1)
            order by finished_at
            limit $2
            for update skip locked
        )
        "
        )
    };
}

pub(crate) const PURGE_DONE: &str = purge_sql!("'succeeded', 'cancelled'");
pub(crate) const PURGE_DEAD: &str = purge_sql!("'dead'");

/// Deletes up to `limit` jobs that finished more than `older_than` ago, with one of the
/// `PURGE` statements. Batched so one purge never holds a huge lock set or bloats WAL
/// in one go.
pub(crate) async fn purge(
    pool: &PgPool,
    statement: &'static str,
    older_than: Duration,
    limit: u32,
) -> Result<u64> {
    let deleted = sqlx::query(statement)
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
    match (&filter.group_key, &filter.queue) {
        (Some(_), None) => {
            return Err(CoreError::validation("group_key needs queue"));
        }
        (Some(group), Some(_)) => validate_group_key(group)?,
        (None, _) => {}
    }
    if filter.kind.is_some() && filter.queue.is_none() {
        return Err(CoreError::validation("kind needs queue"));
    }
    let mut query = QueryBuilder::<Postgres>::new("--sql list jobs\n");
    if filter.group_key.is_some() && filter.state.is_none() {
        // the group index is ordered within each state: read one page per state and
        // merge, instead of sorting the whole group
        query.push("select page.* from unnest(").push_bind(
            JobState::ALL
                .iter()
                .map(|state| state.as_str())
                .collect::<Vec<_>>(),
        );
        query.push("::text[]) as s(name) cross join lateral (");
        push_page(&mut query, &filter);
        query.push(") page order by created_at desc, id desc limit ");
        query.push_bind(i64::from(filter.effective_limit()));
    } else {
        push_page(&mut query, &filter);
    }
    let rows: Vec<JobRow> = query.build_query_as().fetch_all(pool).await.map_err(db)?;
    into_jobs(rows)
}

/// One page of jobs. Only the filters present go into the WHERE clause: `$1 is null
/// or ...` hides which index applies and defeats generic plans. Keyset pagination:
/// "older than the cursor" stays fast on page 1000, where OFFSET would scan and throw
/// away every earlier row.
fn push_page(query: &mut QueryBuilder<Postgres>, filter: &ListFilter) {
    query.push(concat!(
        "select ",
        job_columns!("j."),
        " from jobs j where true"
    ));
    if let Some(queue) = &filter.queue {
        query.push(" and j.queue = ").push_bind(queue.clone());
    }
    if let Some(group) = &filter.group_key {
        query.push(" and j.group_key = ").push_bind(group.clone());
    }
    if let Some(kind) = &filter.kind {
        query.push(" and j.kind = ").push_bind(kind.clone());
    }
    match filter.state {
        Some(state) => {
            query.push(" and j.state = ").push_bind(state.as_str());
        }
        None if filter.group_key.is_some() => {
            query.push(" and j.state = s.name");
        }
        None => {}
    }
    if let Some(before) = filter.before {
        query
            .push(" and (j.created_at, j.id) < (")
            .push_bind(before.created_at)
            .push(", ")
            .push_bind(before.id)
            .push(")");
    }
    query
        .push(" order by j.created_at desc, j.id desc limit ")
        .push_bind(i64::from(filter.effective_limit()));
}

pub(crate) async fn cancel(pool: &PgPool, id: Uuid) -> Result<Job> {
    let row: Option<JobRow> = sqlx::query_as(concat!(
        r"
        --sql cancel
        update jobs
           set state = case when state = 'running' then state else 'cancelled' end,
               finished_at = case when state <> 'running' then now() end,
               cancel_requested_at = case
                   when state = 'running' then coalesce(cancel_requested_at, now())
               end
         where id = $1 and state in ('available', 'running', 'dead')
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
               cancel_requested_at = null, parked = false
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
