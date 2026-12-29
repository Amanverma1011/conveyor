//! Cron schedules.

use conveyor_core::{CoreError, CronSchedule, NewCronSchedule, NewJob, Result, next_fire_after};
use sqlx::{Acquire, PgPool, Postgres, Transaction};
use time::OffsetDateTime;

use crate::enqueue::insert_job;
use crate::rows::ScheduleRow;
use crate::store::{db, db_now, notify};

/// Enqueues the job for one due tick and advances the schedule. Returns whether a
/// job was created.
pub(crate) async fn fire_schedule(
    tx: &mut Transaction<'_, Postgres>,
    schedule: &ScheduleRow,
    now: OffsetDateTime,
) -> Result<bool> {
    // two guards against double fires: the row lock taken by the caller, and an
    // idempotency key derived from the tick, in case a tick is ever retried.
    let tick = schedule.next_run_at;
    let job = NewJob::new(&schedule.queue, &schedule.kind, schedule.payload.clone())
        .priority(schedule.priority)
        .max_attempts(schedule.max_attempts)
        .timeout_secs(schedule.timeout_secs)
        .idempotency_key(format!("cron:{}:{}", schedule.name, tick.unix_timestamp()));
    let fired = insert_job(tx, &job).await?.is_some();
    if fired {
        notify(tx, &schedule.queue).await?;
    }
    // missed ticks (all replicas down for an hour) fire once, not 60 times.
    let next = next_fire_after(&schedule.cron, &schedule.timezone, tick.max(now))?;
    sqlx::query(
        "update cron_schedules set next_run_at = $2, last_enqueued_at = now() where name = $1",
    )
    .bind(&schedule.name)
    .bind(next)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    Ok(fired)
}

pub(crate) async fn upsert_schedule(
    pool: &PgPool,
    schedule: NewCronSchedule,
) -> Result<CronSchedule> {
    let expr = schedule.validate()?;
    let mut tx = pool.begin().await.map_err(db)?;
    let next_run_at = next_fire_after(&expr, &schedule.timezone, db_now(&mut tx).await?)?;
    let row: ScheduleRow = sqlx::query_as(
        r"
        --sql upsert schedule
        insert into cron_schedules (name, queue, kind, payload, cron, cron_source, enabled, next_run_at, timezone, priority, max_attempts, timeout_secs)
        values ($1, $2, $3, $4, $5, $8, $6, $7, $9, $10, $11, $12)
        on conflict (name) do update
           set queue = excluded.queue, kind = excluded.kind, payload = excluded.payload,
               cron = excluded.cron, cron_source = excluded.cron_source, enabled = excluded.enabled,
               timezone = excluded.timezone, priority = excluded.priority,
               max_attempts = excluded.max_attempts, timeout_secs = excluded.timeout_secs,
               -- an unchanged re-save (deploy scripts) keeps a due tick due
               next_run_at = case
                   when cron_schedules.cron = excluded.cron and cron_schedules.enabled = excluded.enabled
                        and cron_schedules.timezone = excluded.timezone
                   then cron_schedules.next_run_at
                   else excluded.next_run_at
               end,
               updated_at = now()
        returning name, queue, kind, payload, cron, cron_source, timezone, priority, max_attempts, timeout_secs, enabled, next_run_at, last_enqueued_at
        ",
    )
    .bind(&schedule.name)
    .bind(&schedule.queue)
    .bind(&schedule.kind)
    .bind(&schedule.payload)
    .bind(&expr)
    .bind(schedule.enabled)
    .bind(next_run_at)
    .bind(schedule.cron.trim())
    .bind(&schedule.timezone)
    .bind(schedule.priority)
    .bind(schedule.max_attempts)
    .bind(schedule.timeout_secs)
    .fetch_one(&mut *tx)
    .await
    .map_err(db)?;
    tx.commit().await.map_err(db)?;
    Ok(row.into())
}

pub(crate) async fn list_schedules(pool: &PgPool) -> Result<Vec<CronSchedule>> {
    let rows: Vec<ScheduleRow> = sqlx::query_as(
        "select name, queue, kind, payload, cron, cron_source, timezone, priority, max_attempts, timeout_secs, enabled, next_run_at, last_enqueued_at from cron_schedules order by name",
    )
    .fetch_all(pool)
    .await
    .map_err(db)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

pub(crate) async fn get_schedule(pool: &PgPool, name: &str) -> Result<CronSchedule> {
    let row: Option<ScheduleRow> = sqlx::query_as(
        "select name, queue, kind, payload, cron, cron_source, timezone, priority, max_attempts, timeout_secs, enabled, next_run_at, last_enqueued_at from cron_schedules where name = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    row.map(Into::into).ok_or(CoreError::NotFound)
}

pub(crate) async fn delete_schedule(pool: &PgPool, name: &str) -> Result<()> {
    let deleted = sqlx::query("delete from cron_schedules where name = $1")
        .bind(name)
        .execute(pool)
        .await
        .map_err(db)?
        .rows_affected();
    if deleted == 1 {
        Ok(())
    } else {
        Err(CoreError::NotFound)
    }
}

pub(crate) async fn enqueue_due_cron(pool: &PgPool, limit: u32) -> Result<u64> {
    let mut tx = pool.begin().await.map_err(db)?;
    let due: Vec<ScheduleRow> = sqlx::query_as(
        r"
        --sql enqueue due cron
        select name, queue, kind, payload, cron, cron_source, timezone, priority, max_attempts, timeout_secs, enabled, next_run_at, last_enqueued_at
        from cron_schedules
        where enabled and next_run_at <= now()
        order by next_run_at
        limit $1
        for update skip locked
        ",
    )
    .bind(i64::from(limit))
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;

    let now = db_now(&mut tx).await?;
    let mut created = 0;
    for schedule in due {
        // each schedule runs in its own savepoint: one that cannot fire (a row
        // this release cannot parse, say) is rolled back and the rest still fire.
        let mut savepoint = tx.begin().await.map_err(db)?;
        match fire_schedule(&mut savepoint, &schedule, now).await {
            Ok(fired) => {
                savepoint.commit().await.map_err(db)?;
                created += u64::from(fired);
            }
            Err(error) => {
                savepoint.rollback().await.map_err(db)?;
                tracing::error!(schedule = %schedule.name, %error, "cron schedule could not fire; skipping it");
            }
        }
    }
    tx.commit().await.map_err(db)?;
    Ok(created)
}
