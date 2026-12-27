//! Worker sessions: who is connected, and which ready jobs nobody can run.

use std::time::Duration;

use conveyor_core::{Result, WorkerSession, validate_queue_name};
use sqlx::PgPool;
use uuid::Uuid;

use crate::store::{db, secs};

pub(crate) async fn announce(pool: &PgPool, session: &WorkerSession) -> Result<()> {
    sqlx::query(
        r"
        --sql announce worker
        insert into worker_sessions (session_id, worker_id, queue, kinds, transport)
        values ($1, $2, $3, $4, $5)
        on conflict (session_id) do update set last_seen_at = now()
        ",
    )
    .bind(session.session_id)
    .bind(&session.worker_id)
    .bind(&session.queue)
    .bind(&session.kinds)
    .bind(session.transport.as_str())
    .execute(pool)
    .await
    .map_err(db)?;
    Ok(())
}

pub(crate) async fn forget(pool: &PgPool, session_id: Uuid) -> Result<()> {
    sqlx::query("delete from worker_sessions where session_id = $1")
        .bind(session_id)
        .execute(pool)
        .await
        .map_err(db)?;
    Ok(())
}

pub(crate) async fn purge(pool: &PgPool, silent_for: Duration) -> Result<u64> {
    let deleted = sqlx::query(
        r"
        --sql purge worker sessions
        delete from worker_sessions where last_seen_at < now() - make_interval(secs => $1)
        ",
    )
    .bind(secs(silent_for))
    .execute(pool)
    .await
    .map_err(db)?
    .rows_affected();
    Ok(deleted)
}

pub(crate) async fn unclaimed(pool: &PgPool, queue: &str) -> Result<i64> {
    validate_queue_name(queue)?;
    // the array is built once, then compared per ready row. With no live worker it
    // is empty and every ready job counts.
    sqlx::query_scalar(
        r"
        --sql unclaimed jobs
        select count(*) from jobs
        where queue = $1 and state = 'available' and not parked and run_at <= now()
          and kind <> all (array(
              select distinct unnest(kinds) from worker_sessions
              where queue = $1 and last_seen_at > now() - make_interval(secs => $2)
          ))
        ",
    )
    .bind(queue)
    .bind(secs(WorkerSession::LIVE_FOR))
    .fetch_one(pool)
    .await
    .map_err(db)
}
