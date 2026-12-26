//! The lease protocol: claim, heartbeat, complete, fail and reaping. Every
//! worker write is conditional on the lease token and `state = 'running'`.

use std::time::Duration;

use conveyor_core::{
    CoreError, FailureKind, FailureOutcome, Heartbeat, Job, JobState, Lease, Result, RetryPolicy,
    decide_failure,
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::rows::{JobRow, into_jobs, job_columns};
use crate::store::{db, secs};

/// Longest error message stored per attempt. Handlers can return huge errors (a
/// whole HTTP body); the row should not grow without bound.
const MAX_ERROR_BYTES: usize = 4096;

/// Makes a handler error storable: drops NUL characters, which Postgres `text`
/// rejects (an echoed binary body would otherwise block recording the failure),
/// and cuts the result to at most `MAX_ERROR_BYTES` without splitting a character.
fn sanitize_error(message: &str) -> String {
    let mut clean: String = message.chars().filter(|&c| c != '\0').collect();
    if clean.len() > MAX_ERROR_BYTES {
        let mut end = MAX_ERROR_BYTES;
        while !clean.is_char_boundary(end) {
            end -= 1;
        }
        clean.truncate(end);
    }
    clean
}

pub(crate) async fn claim(
    pool: &PgPool,
    queue: &str,
    worker_id: &str,
    limit: u32,
    lease_for: Duration,
    kinds: Option<&[String]>,
) -> Result<Vec<Job>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    // SKIP LOCKED: concurrent claimers skip rows another transaction has locked
    // instead of queueing behind it, so N workers take N different batches in
    // parallel. The new lease token fences this attempt.
    let rows: Vec<JobRow> = sqlx::query_as(concat!(
        r"
        --sql claim
        with next as (
            select id from jobs
            where queue = $1 and state = 'available' and run_at <= now()
              -- the kind filter is applied to rows the claim index returns; kind
              -- is not in the index, so a queue full of other kinds is skipped over
              and ($5::text[] is null or kind = any($5))
            order by priority desc, run_at, id
            limit $2
            for update skip locked
        )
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
        job_columns!("j."),
        r"
        "
    ))
    .bind(queue)
    .bind(i64::from(limit))
    .bind(worker_id)
    .bind(secs(lease_for))
    .bind(kinds)
    .fetch_all(pool)
    .await
    .map_err(db)?;
    let mut jobs = into_jobs(rows)?;
    // UPDATE ... RETURNING does not keep the CTE's order.
    jobs.sort_by(|a, b| b.priority.cmp(&a.priority).then(a.run_at.cmp(&b.run_at)));
    Ok(jobs)
}

pub(crate) async fn heartbeat(
    pool: &PgPool,
    lease: Lease,
    lease_for: Duration,
) -> Result<Heartbeat> {
    let cancel_requested: Option<bool> = sqlx::query_scalar(
        r"
        --sql heartbeat
        update jobs set lease_expires_at = now() + make_interval(secs => $3)
        where id = $1 and lease_token = $2 and state = 'running'
        returning cancel_requested_at is not null
        ",
    )
    .bind(lease.job_id)
    .bind(lease.token)
    .bind(secs(lease_for))
    .fetch_optional(pool)
    .await
    .map_err(db)?;
    match cancel_requested {
        Some(true) => Ok(Heartbeat::CancelRequested),
        Some(false) => Ok(Heartbeat::Renewed),
        None => Err(CoreError::LeaseLost),
    }
}

pub(crate) async fn finish_cancelled(pool: &PgPool, lease: Lease) -> Result<()> {
    let updated = sqlx::query(
        r"
        --sql finish cancelled
        update jobs
           set state = 'cancelled', finished_at = now(),
               lease_token = null, lease_expires_at = null, locked_by = null
         where id = $1 and lease_token = $2 and state = 'running'
        ",
    )
    .bind(lease.job_id)
    .bind(lease.token)
    .execute(pool)
    .await
    .map_err(db)?
    .rows_affected();
    if updated == 1 {
        Ok(())
    } else {
        Err(CoreError::LeaseLost)
    }
}

pub(crate) async fn complete(pool: &PgPool, lease: Lease) -> Result<()> {
    let updated = sqlx::query(
        r"
        --sql complete
        update jobs
           set state = 'succeeded', finished_at = now(),
               lease_token = null, lease_expires_at = null, locked_by = null
         where id = $1 and lease_token = $2 and state = 'running'
        ",
    )
    .bind(lease.job_id)
    .bind(lease.token)
    .execute(pool)
    .await
    .map_err(db)?
    .rows_affected();
    if updated == 1 {
        Ok(())
    } else {
        Err(CoreError::LeaseLost)
    }
}

pub(crate) async fn fail(
    pool: &PgPool,
    lease: Lease,
    error: &str,
    outcome: FailureOutcome,
) -> Result<()> {
    let (state, retry_in_secs) = match outcome {
        FailureOutcome::RetryAfter(delay) => (JobState::Available, Some(secs(delay))),
        FailureOutcome::Dead => (JobState::Dead, None),
    };
    let updated = sqlx::query(
        r"
        --sql fail
        update jobs
           -- a job someone asked to cancel is not retried
           set state = case when cancel_requested_at is null then $3 else 'cancelled' end,
               run_at = case when $4::float8 is null then run_at else now() + make_interval(secs => $4) end,
               finished_at = case when $3 = 'dead' or cancel_requested_at is not null then now() end,
               last_error = $5,
               lease_token = null, lease_expires_at = null, locked_by = null
         where id = $1 and lease_token = $2 and state = 'running'
        ",
    )
    .bind(lease.job_id)
    .bind(lease.token)
    .bind(state.as_str())
    .bind(retry_in_secs)
    .bind(sanitize_error(error))
    .execute(pool)
    .await
    .map_err(db)?
    .rows_affected();
    if updated == 1 {
        Ok(())
    } else {
        Err(CoreError::LeaseLost)
    }
}

/// What happens to each expired job, as the columns the update unnests.
#[derive(Default)]
struct Verdicts {
    ids: Vec<Uuid>,
    states: Vec<&'static str>,
    delays: Vec<Option<f64>>,
}

impl Verdicts {
    fn decide(expired: Vec<(Uuid, i32, i32)>, policy: &RetryPolicy) -> Self {
        let mut verdicts = Self::default();
        for (id, attempt, max_attempts) in expired {
            let kind = FailureKind::Retryable;
            let (state, delay) =
                match decide_failure(attempt, max_attempts, kind, policy, rand::random()) {
                    FailureOutcome::RetryAfter(delay) => (JobState::Available, Some(secs(delay))),
                    FailureOutcome::Dead => (JobState::Dead, None),
                };
            verdicts.ids.push(id);
            verdicts.states.push(state.as_str());
            verdicts.delays.push(delay);
        }
        verdicts
    }
}

pub(crate) async fn reap_expired(pool: &PgPool, policy: &RetryPolicy, limit: u32) -> Result<u64> {
    let mut tx = pool.begin().await.map_err(db)?;
    // lock the expired rows so two reapers (one per API replica) never process
    // the same job. A worker that comes back late is fenced by the cleared token.
    let expired: Vec<(Uuid, i32, i32)> = sqlx::query_as(
        r"
        --sql reap expired lock
        select id, attempt, max_attempts from jobs
        where state = 'running' and lease_expires_at < now()
        order by lease_expires_at
        limit $1
        for update skip locked
        ",
    )
    .bind(i64::from(limit))
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    if expired.is_empty() {
        return Ok(0);
    }

    let verdicts = Verdicts::decide(expired, policy);
    let reaped = sqlx::query(
        r"
        --sql reap expired update
        update jobs j
           set state = case when j.cancel_requested_at is null then u.state else 'cancelled' end,
               run_at = case when u.delay is null then j.run_at else now() + make_interval(secs => u.delay) end,
               finished_at = case when u.state = 'dead' or j.cancel_requested_at is not null then now() end,
               last_error = 'lease expired: the worker crashed, was killed or stopped heartbeating',
               lease_token = null, lease_expires_at = null, locked_by = null
          from unnest($1::uuid[], $2::text[], $3::float8[]) as u(id, state, delay)
         where j.id = u.id
        ",
    )
    .bind(&verdicts.ids)
    .bind(&verdicts.states)
    .bind(&verdicts.delays)
    .execute(&mut *tx)
    .await
    .map_err(db)?
    .rows_affected();
    tx.commit().await.map_err(db)?;
    Ok(reaped)
}
#[cfg(test)]
mod tests {
    use super::sanitize_error;

    #[test]
    fn truncation_respects_char_boundaries() {
        let message = "é".repeat(5000);
        let cut = sanitize_error(&message);
        assert!(cut.len() <= super::MAX_ERROR_BYTES);
        assert!(cut.chars().all(|c| c == 'é'));
    }

    #[test]
    fn nul_characters_are_dropped() {
        assert_eq!(sanitize_error("bad\0body\0"), "badbody");
    }
}
