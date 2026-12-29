//! Reading and changing pauses and limits. [`crate::claim`] enforces them.
//!
//! Every claim checks `pauses`, so a pause holds at once. Skipping the jobs of a paused
//! group one by one gets slow when there are many, so [`settle`] then parks them: a
//! parked job is not in the claim indexes. Jobs of paused queues and kinds need no
//! parking, because a claim skips those as a whole.

use conveyor_core::{
    CoreError, KindLimit, PauseTarget, QueueControls, Result, validate_pause, validate_queue_name,
};
use sqlx::{PgPool, Postgres, Transaction};

use crate::store::{db, notify};

/// The columns that identify a pause.
fn columns(target: &PauseTarget) -> (&'static str, &str) {
    match target {
        PauseTarget::Queue => ("queue", ""),
        PauseTarget::Kind(kind) => ("kind", kind),
        PauseTarget::Group(group) => ("group", group),
    }
}

/// Pausing twice changes nothing.
pub(crate) async fn pause(pool: &PgPool, queue: &str, target: &PauseTarget) -> Result<()> {
    validate_pause(queue, target)?;
    let (scope, name) = columns(target);
    sqlx::query(
        "insert into pauses (queue, scope, name) values ($1, $2, $3) on conflict do nothing",
    )
    .bind(queue)
    .bind(scope)
    .bind(name)
    .execute(pool)
    .await
    .map_err(db)?;
    Ok(())
}

/// Resuming what is not paused changes nothing. Wakes the queue's workers.
pub(crate) async fn resume(pool: &PgPool, queue: &str, target: &PauseTarget) -> Result<()> {
    validate_pause(queue, target)?;
    let (scope, name) = columns(target);
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("delete from pauses where queue = $1 and scope = $2 and name = $3")
        .bind(queue)
        .bind(scope)
        .bind(name)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    if let PauseTarget::Group(_) = target {
        // the first jobs are back at once; the maintenance loop returns the rest
        unpark(&mut tx, SETTLE_ON_RESUME).await?;
    }
    notify(&mut tx, queue).await?;
    tx.commit().await.map_err(db)
}

/// Jobs unparked by a resume itself.
const SETTLE_ON_RESUME: i64 = 5_000;

/// Parks jobs of paused groups and returns jobs whose group is no longer paused, at most
/// `limit` of each. Also repairs what a pause and a resume at the same moment left
/// behind. Returns how many jobs moved.
pub(crate) async fn settle(pool: &PgPool, limit: u32) -> Result<u64> {
    let mut tx = pool.begin().await.map_err(db)?;
    let parked = sqlx::query(
        r"
        --sql park paused groups
        update jobs set parked = true
         where state = 'available' and id = any (array(
            select j.id from pauses p
            cross join lateral (
                select id from jobs
                where queue = p.queue and group_key = p.name and state = 'available' and not parked
                limit $1
                for update skip locked
            ) j
            where p.scope = 'group'
            limit $1
         ))
        ",
    )
    .bind(i64::from(limit))
    .execute(&mut *tx)
    .await
    .map_err(db)?
    .rows_affected();
    let (returned, queues) = unpark(&mut tx, i64::from(limit)).await?;
    for queue in &queues {
        notify(&mut tx, queue).await?;
    }
    tx.commit().await.map_err(db)?;
    Ok(parked + returned)
}

/// Returns how many jobs it put back and the queues they are in.
async fn unpark(tx: &mut Transaction<'_, Postgres>, limit: i64) -> Result<(u64, Vec<String>)> {
    let (count, queues): (i64, Vec<String>) = sqlx::query_as(
        r"
        --sql unpark resumed groups
        with back as (
            update jobs set parked = false
             where state = 'available' and id = any (array(
                select j.id from jobs j
                where j.state = 'available' and j.parked
                  and not exists (
                      select 1 from pauses p
                      where p.queue = j.queue and p.scope = 'group' and p.name = j.group_key)
                limit $1
                for update skip locked
             ))
            returning queue
        )
        select count(*), coalesce(array_agg(distinct queue), '{}') from back
        ",
    )
    .bind(limit)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    Ok((count.unsigned_abs(), queues))
}

pub(crate) async fn set_limit(pool: &PgPool, queue: &str, limit: KindLimit) -> Result<KindLimit> {
    validate_queue_name(queue)?;
    let limit = limit.normalize()?;
    let mut tx = pool.begin().await.map_err(db)?;
    // a changed limit keeps the tokens it had, so saving it again grants no new burst
    sqlx::query(
        r"
        --sql set kind limit
        insert into kind_limits (queue, kind, rate_per_sec, burst, max_running, tokens)
        values ($1, $2, $3, $4, $5, coalesce($4, 0))
        on conflict (queue, kind) do update
           set rate_per_sec = excluded.rate_per_sec,
               burst = excluded.burst,
               max_running = excluded.max_running,
               tokens = case when kind_limits.burst is null then excluded.tokens
                             else least(kind_limits.tokens, excluded.tokens) end,
               refilled_at = case when kind_limits.burst is null then now()
                                  else kind_limits.refilled_at end,
               updated_at = now()
        ",
    )
    .bind(queue)
    .bind(&limit.kind)
    .bind(limit.rate_per_sec)
    .bind(limit.burst)
    .bind(limit.max_running)
    .execute(&mut *tx)
    .await
    .map_err(db)?;
    notify(&mut tx, queue).await?;
    tx.commit().await.map_err(db)?;
    Ok(limit)
}

pub(crate) async fn clear_limit(pool: &PgPool, queue: &str, kind: &str) -> Result<()> {
    validate_queue_name(queue)?;
    let mut tx = pool.begin().await.map_err(db)?;
    let deleted = sqlx::query("delete from kind_limits where queue = $1 and kind = $2")
        .bind(queue)
        .bind(kind)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
    if deleted == 0 {
        return Err(CoreError::NotFound);
    }
    notify(&mut tx, queue).await?;
    tx.commit().await.map_err(db)
}

#[derive(sqlx::FromRow)]
struct LimitRow {
    kind: String,
    rate_per_sec: Option<f64>,
    burst: Option<i32>,
    max_running: Option<i32>,
}

pub(crate) async fn get(pool: &PgPool, queue: &str) -> Result<QueueControls> {
    validate_queue_name(queue)?;
    let pauses: Vec<(String, String)> =
        sqlx::query_as("select scope, name from pauses where queue = $1 order by scope, name")
            .bind(queue)
            .fetch_all(pool)
            .await
            .map_err(db)?;
    let limits: Vec<LimitRow> = sqlx::query_as(
        r"
        --sql list kind limits
        select kind, rate_per_sec, burst, max_running from kind_limits
        where queue = $1 order by kind
        ",
    )
    .bind(queue)
    .fetch_all(pool)
    .await
    .map_err(db)?;
    let mut controls = QueueControls {
        queue: queue.to_owned(),
        limits: limits
            .into_iter()
            .map(|row| KindLimit {
                kind: row.kind,
                rate_per_sec: row.rate_per_sec,
                burst: row.burst,
                max_running: row.max_running,
            })
            .collect(),
        ..QueueControls::default()
    };
    for (scope, name) in pauses {
        match scope.as_str() {
            "queue" => controls.paused = true,
            "kind" => controls.paused_kinds.push(name),
            _ => controls.paused_groups.push(name),
        }
    }
    Ok(controls)
}
