//! Claiming jobs: the hot path.

use conveyor_core::{ClaimRequest, Job, Result};
use sqlx::PgPool;

use crate::rows::{JobRow, into_jobs, job_columns};
use crate::store::{db, secs};

/// Shared tail of both claim statements: leases the rows in `next`.
macro_rules! lease_next {
    () => {
        concat!(
            r"
        update jobs j
           set state = 'running',
               attempt = j.attempt + 1,
               lease_token = gen_random_uuid(),
               lease_expires_at = now() + make_interval(secs => $4),
               locked_by = $3,
               started_at = now(),
               cancel_requested_at = null
          from next
         where j.id = next.id
        returning ",
            job_columns!("j.")
        )
    };
}

// SKIP LOCKED: concurrent claimers skip rows another transaction has locked instead
// of queueing behind it, so N workers take N different batches in parallel. The new
// lease token fences this attempt.
//
// The kind filter is applied to rows the index returns; kind is not in the index, so
// a queue full of other kinds is skipped over.
const BY_PRIORITY: &str = concat!(
    r"
        --sql claim
        with next as (
            select id from jobs
            where queue = $1 and state = 'available' and run_at <= now()
              and ($5::text[] is null or kind = any($5))
            order by priority desc, run_at, id
            limit $2
            for update skip locked
        )",
    lease_next!()
);

/// First `$6` jobs by age, then the rest of the limit by priority.
const WITH_OLDEST: &str = concat!(
    r"
        --sql claim with oldest share
        with oldest as (
            select id from jobs
            where queue = $1 and state = 'available' and run_at <= now()
              and ($5::text[] is null or kind = any($5))
            order by run_at, id
            limit $6
            for update skip locked
        ), top as (
            select id from jobs
            where queue = $1 and state = 'available' and run_at <= now()
              and ($5::text[] is null or kind = any($5))
              and id <> all (array(select id from oldest))
            order by priority desc, run_at, id
            limit $2 - (select count(*) from oldest)
            for update skip locked
        ), next as (
            select id from oldest union all select id from top
        )",
    lease_next!()
);

pub(crate) async fn claim(pool: &PgPool, request: &ClaimRequest<'_>) -> Result<Vec<Job>> {
    if request.limit == 0 {
        return Ok(Vec::new());
    }
    let statement = if request.oldest == 0 {
        BY_PRIORITY
    } else {
        WITH_OLDEST
    };
    let mut query = sqlx::query_as::<_, JobRow>(statement)
        .bind(request.queue)
        .bind(i64::from(request.limit))
        .bind(request.worker_id)
        .bind(secs(request.lease_for))
        .bind(request.kinds);
    if request.oldest > 0 {
        query = query.bind(i64::from(request.oldest.min(request.limit)));
    }
    let mut jobs = into_jobs(query.fetch_all(pool).await.map_err(db)?)?;
    // UPDATE ... RETURNING does not keep the CTE's order
    jobs.sort_by(|a, b| b.priority.cmp(&a.priority).then(a.run_at.cmp(&b.run_at)));
    Ok(jobs)
}
