//! Counting and changing all jobs of one group, through `jobs_group_idx`.

use conveyor_core::{GroupChange, GroupStats, Result, validate_group_key, validate_queue_name};
use sqlx::PgPool;

use crate::store::{db, notify};

/// Most jobs changed by one call.
const BATCH: i64 = 10_000;

fn validate(queue: &str, group: &str) -> Result<()> {
    validate_queue_name(queue)?;
    validate_group_key(group)
}

pub(crate) async fn stats(pool: &PgPool, queue: &str, group: &str) -> Result<GroupStats> {
    validate(queue, group)?;
    let counts: Vec<(String, i64)> = sqlx::query_as(
        r"
        --sql group stats
        select state, count(*) from jobs where queue = $1 and group_key = $2 group by state
        ",
    )
    .bind(queue)
    .bind(group)
    .fetch_all(pool)
    .await
    .map_err(db)?;
    let of = |state: &str| {
        counts
            .iter()
            .find(|(name, _)| name == state)
            .map_or(0, |(_, count)| *count)
    };
    Ok(GroupStats {
        queue: queue.to_owned(),
        group_key: group.to_owned(),
        available: of("available"),
        running: of("running"),
        succeeded: of("succeeded"),
        dead: of("dead"),
        cancelled: of("cancelled"),
    })
}

/// Cancels waiting jobs and asks the workers of running ones to stop, like
/// [`crate::jobs::cancel`] does for one job.
pub(crate) async fn cancel(pool: &PgPool, queue: &str, group: &str) -> Result<GroupChange> {
    validate(queue, group)?;
    let (changed, requested): (i64, i64) = sqlx::query_as(
        r"
        --sql cancel group
        with target as (
            select id from jobs
            where queue = $1 and group_key = $2
              and (state = 'available' or (state = 'running' and cancel_requested_at is null))
            limit $3
            for update
        ), done as (
            update jobs j
               set state = case when j.state = 'available' then 'cancelled' else j.state end,
                   finished_at = case when j.state = 'available' then now() end,
                   cancel_requested_at = case when j.state = 'running' then now() end
              from target
             where j.id = target.id and j.state in ('available', 'running')
            returning j.state
        )
        select count(*) filter (where state = 'cancelled'),
               count(*) filter (where state = 'running')
        from done
        ",
    )
    .bind(queue)
    .bind(group)
    .bind(BATCH)
    .fetch_one(pool)
    .await
    .map_err(db)?;
    Ok(GroupChange {
        changed: changed.unsigned_abs(),
        requested: requested.unsigned_abs(),
        more: changed + requested >= BATCH,
    })
}

/// Requeues dead jobs with a fresh attempt budget.
pub(crate) async fn retry(pool: &PgPool, queue: &str, group: &str) -> Result<GroupChange> {
    validate(queue, group)?;
    let mut tx = pool.begin().await.map_err(db)?;
    let changed = sqlx::query(
        r"
        --sql retry group
        update jobs
           set state = 'available', attempt = 0, run_at = now(), finished_at = null,
               cancel_requested_at = null, parked = false
         where id in (
            select id from jobs
            where queue = $1 and group_key = $2 and state = 'dead'
            limit $3
            for update
         ) and state = 'dead'
        ",
    )
    .bind(queue)
    .bind(group)
    .bind(BATCH)
    .execute(&mut *tx)
    .await
    .map_err(db)?
    .rows_affected();
    if changed > 0 {
        notify(&mut tx, queue).await?;
    }
    tx.commit().await.map_err(db)?;
    Ok(GroupChange {
        changed,
        requested: 0,
        more: changed >= BATCH.unsigned_abs(),
    })
}
