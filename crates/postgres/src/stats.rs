//! Queue depth queries. Each count is a separate subquery so each can use the
//! index that covers it:
//! * ready, scheduled, oldest ready: `jobs_kind_priority_idx` (partial on `available`)
//! * running: `jobs_lease_idx` (partial on `running`, bounded by worker slots)
//! * dead: `jobs_dead_queue_idx` (partial on `dead`, index-only)
//! * succeeded, cancelled: `jobs_state_created_idx`, on request only

use conveyor_core::{QueueGauges, QueueStats, Result, validate_queue_name};
use sqlx::PgPool;

use crate::store::db;

pub(crate) async fn gauges(pool: &PgPool, queue: &str) -> Result<QueueGauges> {
    validate_queue_name(queue)?;
    let row: (i64, i64, i64, i64, Option<f64>) = sqlx::query_as(
        r"
        --sql queue gauges
        select
            (select count(*) from jobs where queue = $1 and state = 'available' and run_at <= now()),
            (select count(*) from jobs where queue = $1 and state = 'available' and run_at > now()),
            (select count(*) from jobs where queue = $1 and state = 'running'),
            (select count(*) from jobs where queue = $1 and state = 'dead'),
            (select extract(epoch from now() - min(run_at))::float8
               from jobs where queue = $1 and state = 'available' and run_at <= now())
        ",
    )
    .bind(queue)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    Ok(QueueGauges {
        queue: queue.to_owned(),
        ready: row.0,
        scheduled: row.1,
        running: row.2,
        dead: row.3,
        oldest_ready_age_secs: row.4,
    })
}

pub(crate) async fn stats(pool: &PgPool, queue: &str) -> Result<QueueStats> {
    let live = gauges(pool, queue).await?;
    let (succeeded, cancelled): (i64, i64) = sqlx::query_as(
        r"
        --sql queue finished counts
        select
            (select count(*) from jobs where queue = $1 and state = 'succeeded'),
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
        scheduled: live.scheduled,
        running: live.running,
        succeeded,
        dead: live.dead,
        cancelled,
        oldest_ready_age_secs: live.oldest_ready_age_secs,
    })
}
