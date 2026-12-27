//! Claiming jobs: the hot path.

use conveyor_core::{ClaimRequest, Job, Result};
use sqlx::PgPool;

use crate::rows::{JobRow, into_jobs, job_columns};
use crate::store::{db, secs};

/// Jobs of one kind that are ready to run, `w` being a row of `wanted`.
macro_rules! ready {
    () => {
        "from jobs j where j.queue = $1 and j.kind = w.kind and j.state = 'available' and j.run_at <= now()"
    };
}

// Each kind is read separately, through its own part of the index, so jobs of kinds
// this worker does not take cost nothing however many wait. What comes out is merged
// by priority.
//
// Locking `limit` jobs of every kind and keeping only the best would hide the surplus
// from other workers for a moment. So `peek` first reads, without locks, how the best
// `limit` jobs are spread over the kinds, and only that many of each are locked. With
// `$7` (greedy) every kind gets the full limit instead: right when there is only one
// kind, and the fallback when other workers got to all the peeked jobs first.
//
// `$6` of the jobs are taken by age whatever their priority.
//
// SKIP LOCKED: concurrent claimers skip rows another transaction has locked instead of
// queueing behind it, so N workers take N different batches in parallel. The new lease
// token fences this attempt.
const CLAIM: &str = concat!(
    r"
        --sql claim
        with wanted as materialized (
            select kind from unnest($5::text[]) as k(kind)
        ), peek_old as materialized (
            select c.kind from wanted w cross join lateral (
                select j.kind, j.run_at, j.id ",
    ready!(),
    r"
                order by j.run_at, j.id limit $6
            ) c
            where not $7
            order by c.run_at, c.id limit $6
        ), peek_top as materialized (
            select c.kind from wanted w cross join lateral (
                select j.kind, j.priority, j.run_at, j.id ",
    ready!(),
    r"
                order by j.priority desc, j.run_at, j.id limit $2 - $6
            ) c
            where not $7
            order by c.priority desc, c.run_at, c.id limit $2 - $6
        ), quota as materialized (
            select w.kind,
                   case when $7 then $6 else (select count(*) from peek_old p where p.kind = w.kind) end as old,
                   case when $7 then $2 else (select count(*) from peek_top p where p.kind = w.kind) end as top
            from wanted w
        ), oldest as materialized (
            select c.id from quota w cross join lateral (
                select j.id, j.run_at ",
    ready!(),
    r"
                order by j.run_at, j.id limit w.old
                for update skip locked
            ) c
            order by c.run_at, c.id limit $6
        ), top as materialized (
            select c.id from quota w cross join lateral (
                select j.id, j.priority, j.run_at ",
    ready!(),
    r"
                  and j.id <> all (array(select id from oldest))
                order by j.priority desc, j.run_at, j.id limit w.top
                for update skip locked
            ) c
            order by c.priority desc, c.run_at, c.id
            limit $2 - (select count(*) from oldest)
        ), next as (
            select id from oldest union all select id from top
        )
        update jobs j
           set state = 'running',
               attempt = j.attempt + 1,
               lease_token = gen_random_uuid(),
               lease_expires_at = now() + make_interval(secs => $4),
               locked_by = $3,
               started_at = now(),
               cancel_requested_at = null
         -- an array, not a join: the planner overestimates the CTEs and would read the
         -- whole table to join them
         where j.id = any (array(select id from next))
        returning ",
    job_columns!("j.")
);

pub(crate) async fn claim(pool: &PgPool, request: &ClaimRequest<'_>) -> Result<Vec<Job>> {
    if request.limit == 0 {
        return Ok(Vec::new());
    }
    let waiting;
    let kinds = if let Some(kinds) = request.kinds {
        kinds
    } else {
        waiting = waiting_kinds(pool, request.queue).await?;
        &waiting
    };
    if kinds.is_empty() {
        return Ok(Vec::new());
    }
    let single = kinds.len() == 1;
    let mut rows = run(pool, request, kinds, single).await?;
    if rows.is_empty() && !single {
        rows = run(pool, request, kinds, true).await?;
    }
    let mut jobs = into_jobs(rows)?;
    // UPDATE ... RETURNING does not keep the CTE's order
    jobs.sort_by(|a, b| b.priority.cmp(&a.priority).then(a.run_at.cmp(&b.run_at)));
    Ok(jobs)
}

async fn run(
    pool: &PgPool,
    request: &ClaimRequest<'_>,
    kinds: &[String],
    greedy: bool,
) -> Result<Vec<JobRow>> {
    sqlx::query_as(CLAIM)
        .bind(request.queue)
        .bind(i64::from(request.limit))
        .bind(request.worker_id)
        .bind(secs(request.lease_for))
        .bind(kinds)
        .bind(i64::from(request.oldest.min(request.limit)))
        .bind(greedy)
        .fetch_all(pool)
        .await
        .map_err(db)
}

/// The kinds with waiting jobs, for a claim that takes any kind. Jumps from one kind to
/// the next in the index instead of reading every job.
async fn waiting_kinds(pool: &PgPool, queue: &str) -> Result<Vec<String>> {
    sqlx::query_scalar(
        r"
        --sql waiting kinds
        with recursive kinds as (
            select min(kind) as kind from jobs where queue = $1 and state = 'available'
            union all
            select (select min(j.kind) from jobs j
                    where j.queue = $1 and j.state = 'available' and j.kind > k.kind)
            from kinds k where k.kind is not null
        )
        select kind from kinds where kind is not null
        ",
    )
    .bind(queue)
    .fetch_all(pool)
    .await
    .map_err(db)
}
