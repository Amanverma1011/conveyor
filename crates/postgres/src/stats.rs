//! Queue depth queries. Each count is a separate subquery so each can use the
//! index that covers it:
//! * due, scheduled, oldest: `jobs_kind_priority_idx` and `jobs_kind_age_idx`
//! * parked: `jobs_parked_idx` (jobs of paused groups, see `controls`)
//! * running: `jobs_lease_idx` (partial on `running`, bounded by worker slots)
//! * dead: `jobs_dead_queue_idx` (partial on `dead`, index-only)
//! * cancelled: `jobs_cancelled_queue_idx` (partial, index-only), on request only
//! * succeeded: counted by triggers in `attempt_totals`, because it is the large one

use conveyor_core::{QueueGauges, QueueStats, Result, validate_queue_name};
use sqlx::PgPool;

use crate::store::db;

#[derive(sqlx::FromRow)]
struct LiveRow {
    due: i64,
    scheduled: i64,
    parked_due: i64,
    parked_later: i64,
    running: i64,
    dead: i64,
    oldest: Option<f64>,
    any_pause: bool,
}

pub(crate) async fn gauges(pool: &PgPool, queue: &str) -> Result<QueueGauges> {
    validate_queue_name(queue)?;
    let row: LiveRow = sqlx::query_as(
        r"
        --sql queue gauges
        select
            (select count(*) from jobs where queue = $1 and state = 'available' and not parked and run_at <= now()) as due,
            (select count(*) from jobs where queue = $1 and state = 'available' and not parked and run_at > now()) as scheduled,
            (select count(*) from jobs where queue = $1 and state = 'available' and parked and run_at <= now()) as parked_due,
            (select count(*) from jobs where queue = $1 and state = 'available' and parked and run_at > now()) as parked_later,
            (select count(*) from jobs where queue = $1 and state = 'running') as running,
            (select count(*) from jobs where queue = $1 and state = 'dead') as dead,
            (select extract(epoch from now() - min(run_at))::float8
               from jobs where queue = $1 and state = 'available' and not parked and run_at <= now()) as oldest,
            exists (select 1 from pauses where queue = $1) as any_pause
        ",
    )
    .bind(queue)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    let (mut ready, mut oldest) = (row.due, row.oldest);
    if row.any_pause {
        (ready, oldest) = unpaused(pool, queue).await?;
    }
    Ok(QueueGauges {
        queue: queue.to_owned(),
        ready,
        // two statements: a job may have come or gone in between
        paused: row.parked_due + (row.due - ready).max(0),
        scheduled: row.scheduled + row.parked_later,
        running: row.running,
        dead: row.dead,
        oldest_ready_age_secs: oldest,
    })
}

/// Ready jobs that no pause holds back, and the age of the oldest. Reads every due job,
/// so it runs only while something in the queue is paused.
async fn unpaused(pool: &PgPool, queue: &str) -> Result<(i64, Option<f64>)> {
    sqlx::query_as(
        r"
        --sql unpaused ready jobs
        select count(*), extract(epoch from now() - min(run_at))::float8
        from ready_jobs($1)
        ",
    )
    .bind(queue)
    .fetch_one(pool)
    .await
    .map_err(db)
}

pub(crate) async fn stats(pool: &PgPool, queue: &str) -> Result<QueueStats> {
    let live = gauges(pool, queue).await?;
    let (succeeded, cancelled): (i64, i64) = sqlx::query_as(
        r"
        --sql queue finished counts
        select
            (select coalesce(sum(case outcome when 'succeeded' then n else -n end), 0)::bigint
               from attempt_totals where queue = $1 and outcome in ('succeeded', 'purged')),
            (select count(*) from jobs where queue = $1 and state = 'cancelled')
        ",
    )
    .bind(queue)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    Ok(QueueStats {
        queue: live.queue,
        ready: live.ready,
        paused: live.paused,
        scheduled: live.scheduled,
        running: live.running,
        succeeded,
        dead: live.dead,
        cancelled,
        oldest_ready_age_secs: live.oldest_ready_age_secs,
    })
}
