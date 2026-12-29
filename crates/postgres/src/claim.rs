//! Claiming jobs: the hot path.

use conveyor_core::{ClaimRequest, Claimed, Job, Result};
use sqlx::{PgConnection, PgPool};

use crate::limits::{self, Allowance, LimitedKinds};
use crate::rows::{JobRow, into_jobs, job_columns};
use crate::store::{db, secs};

/// Jobs of one kind that are ready to run and not in a paused group, `w` being a row of
/// `wanted`.
macro_rules! ready {
    () => {
        r"from jobs j
                where j.queue = $1 and j.kind = w.kind and j.state = 'available' and not j.parked and j.run_at <= now()
                  and (j.group_key is null or j.group_key <> all (array(
                      select p.name from pauses p where p.queue = $1 and p.scope = 'group')))"
    };
}

// each kind is read separately, through its own part of the index, so jobs of kinds
// this worker does not take cost nothing however many wait. What comes out is merged
// by priority, except for `$6` jobs taken by age whatever their priority.
//
// pauses and limits are read here, not from a cache, so they hold for every claim that
// starts after they are set. `$7` is how many jobs of each kind the caller may take
// under its limits; null for a kind without limits, and a kind that has limits after
// all is then left alone.
//
// SKIP LOCKED: concurrent claimers skip rows another transaction has locked instead of
// queueing behind it, so N workers take N different batches in parallel. The new lease
// token fences this attempt.
/// `$quota` defines how many jobs of each kind to lock.
macro_rules! claim_sql {
    ($name:literal, $quota:expr) => {
        concat!(
            "
        --sql ",
            $name,
            r"
        with wanted as materialized (
            select k.kind, coalesce(k.cap, $2) as cap
            from unnest($5::text[], $7::int8[]) as k(kind, cap)
            where k.cap is distinct from 0
              and (k.cap is not null or not exists (
                  select 1 from kind_limits l where l.queue = $1 and l.kind = k.kind))
              and not exists (
                  select 1 from pauses p where p.queue = $1
                    and (p.scope = 'queue' or (p.scope = 'kind' and p.name = k.kind)))
        ), ",
            $quota,
            r", oldest as materialized (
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
        )
    };
}

/// Locks up to the full limit of every kind and keeps the best. Right for one kind.
const FULL: &str = claim_sql!(
    "claim",
    r"quota as materialized (
            select kind, least(cap, $6) as old, cap - least(cap, $6) as top from wanted
        )"
);

/// For several kinds. [`FULL`] would lock many more jobs than it takes and hide them
/// from other workers for a moment, so this first reads, without locks, how the best
/// jobs are spread over the kinds, and locks only that many of each. It can come back
/// empty when other workers got to all of those first; [`FULL`] is the fallback.
const SPREAD: &str = claim_sql!(
    "claim several kinds",
    concat!(
        r"peek_old as materialized (
            select c.kind from wanted w cross join lateral (
                select j.kind, j.run_at, j.id ",
        ready!(),
        r"
                order by j.run_at, j.id limit least(w.cap, $6)
            ) c
            order by c.run_at, c.id limit $6
        ), peek_top as materialized (
            select c.kind from wanted w cross join lateral (
                select j.kind, j.priority, j.run_at, j.id ",
        ready!(),
        r"
                order by j.priority desc, j.run_at, j.id limit least(w.cap, $2 - $6)
            ) c
            order by c.priority desc, c.run_at, c.id limit $2 - $6
        ), quota as materialized (
            select kind, old, least(top, cap - old) as top from (
                select w.kind, w.cap,
                       (select count(*) from peek_old p where p.kind = w.kind) as old,
                       (select count(*) from peek_top p where p.kind = w.kind) as top
                from wanted w
            ) q
        )"
    )
);

pub(crate) async fn claim(
    pool: &PgPool,
    limited: &LimitedKinds,
    request: &ClaimRequest<'_>,
) -> Result<Claimed> {
    if request.limit == 0 {
        return Ok(Claimed::default());
    }
    let mut kinds = match request.kinds {
        Some(kinds) => kinds.to_vec(),
        None => waiting_kinds(pool, request.queue).await?,
    };
    // a kind given twice would be read twice
    kinds.sort_unstable();
    kinds.dedup();
    if kinds.is_empty() {
        return Ok(Claimed::default());
    }
    let with_limits = limited.of(pool, request.queue).await?;
    let limited: Vec<String> = kinds
        .iter()
        .filter(|kind| with_limits.contains(kind))
        .cloned()
        .collect();
    let mut claimed = if limited.is_empty() {
        let mut connection = pool.acquire().await.map_err(db)?;
        Claimed {
            jobs: merged(&mut connection, request, &kinds, &[]).await?,
            retry_in: None,
        }
    } else {
        within_limits(pool, request, &kinds, &limited).await?
    };
    // UPDATE ... RETURNING does not keep the CTE's order
    claimed
        .jobs
        .sort_by(|a, b| b.priority.cmp(&a.priority).then(a.run_at.cmp(&b.run_at)));
    Ok(claimed)
}

/// Claims with the limits of `limited` held. Kinds another claim is busy with are left
/// to it, so claims of other kinds never queue behind each other; only a claim that
/// would come back empty waits for them.
async fn within_limits(
    pool: &PgPool,
    request: &ClaimRequest<'_>,
    kinds: &[String],
    limited: &[String],
) -> Result<Claimed> {
    let mut wait = false;
    loop {
        let mut tx = pool.begin().await.map_err(db)?;
        let mut allowances =
            limits::lock(&mut tx, request.queue, limited, request.limit, wait).await?;
        let jobs = merged(&mut tx, request, kinds, &allowances).await?;
        limits::pay(&mut tx, request.queue, &mut allowances, &jobs).await?;
        tx.commit().await.map_err(db)?;
        if jobs.is_empty() && !wait && allowances.len() < limited.len() {
            wait = true;
            continue;
        }
        let retry_in = if jobs.is_empty() {
            limits::retry_in(pool, request.queue, &allowances).await?
        } else {
            None
        };
        return Ok(Claimed { jobs, retry_in });
    }
}

async fn merged(
    connection: &mut PgConnection,
    request: &ClaimRequest<'_>,
    kinds: &[String],
    allowances: &[Allowance],
) -> Result<Vec<Job>> {
    let caps: Vec<Option<i64>> = kinds
        .iter()
        .map(|kind| {
            let allowance = allowances.iter().find(|a| a.kind == *kind)?;
            Some(i64::from(allowance.cap))
        })
        .collect();
    let single = kinds.len() == 1;
    let mut rows = run(
        connection,
        request,
        kinds,
        &caps,
        if single { FULL } else { SPREAD },
    )
    .await?;
    if rows.is_empty() && !single {
        rows = run(connection, request, kinds, &caps, FULL).await?;
    }
    into_jobs(rows)
}

async fn run(
    connection: &mut PgConnection,
    request: &ClaimRequest<'_>,
    kinds: &[String],
    caps: &[Option<i64>],
    statement: &'static str,
) -> Result<Vec<JobRow>> {
    sqlx::query_as(statement)
        .bind(request.queue)
        .bind(i64::from(request.limit))
        .bind(request.worker_id)
        .bind(secs(request.lease_for))
        .bind(kinds)
        .bind(i64::from(request.oldest.min(request.limit)))
        .bind(caps)
        .fetch_all(connection)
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
            select min(kind) as kind from jobs where queue = $1 and state = 'available' and not parked
            union all
            select (select min(j.kind) from jobs j
                    where j.queue = $1 and j.state = 'available' and not j.parked and j.kind > k.kind)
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
