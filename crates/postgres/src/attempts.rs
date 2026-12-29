//! Attempt history. The statements that end an attempt write its row themselves, with
//! [`record_attempt`]; this module reads the history back.

use conveyor_core::{Attempt, CoreError, Job, Result};
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::store::db;

/// Most attempts returned for one job. Only a job requeued by hand many times has more.
const MAX_ATTEMPTS_LISTED: i64 = 1000;

/// Tail of a statement whose CTE `ended` updated the jobs whose attempt is over.
/// Inserts one history row per job, so the number of rows is the number of updates.
///
/// `ended` returns the row as updated, without its worker. The join reads `jobs` as it
/// was before the statement, where the worker is still set: nothing but the end of the
/// attempt changes it.
macro_rules! record_attempt {
    ($outcome:literal, $error:literal) => {
        concat!(
            "
        insert into job_attempts (job_id, attempt, worker, started_at, outcome, error)
        select ended.id, ended.attempt, before.locked_by, ended.started_at, '",
            $outcome,
            "', ",
            $error,
            "
          from ended join jobs before on before.id = ended.id
        "
        )
    };
}
pub(crate) use record_attempt;

#[derive(sqlx::FromRow)]
struct AttemptRow {
    attempt: i32,
    worker: Option<String>,
    started_at: Option<OffsetDateTime>,
    finished_at: OffsetDateTime,
    outcome: String,
    error: Option<String>,
}

impl TryFrom<AttemptRow> for Attempt {
    type Error = CoreError;

    fn try_from(row: AttemptRow) -> Result<Self> {
        Ok(Self {
            attempt: row.attempt,
            worker: row.worker,
            started_at: row.started_at,
            finished_at: Some(row.finished_at),
            outcome: Some(row.outcome.parse()?),
            error: row.error,
        })
    }
}

/// Oldest first, ending with the attempt in progress.
pub(crate) async fn list(pool: &PgPool, job_id: Uuid) -> Result<Vec<Attempt>> {
    // the job is read first: an attempt that ends in between is then listed twice at
    // worst, never missing, and the duplicate is dropped below
    let job: Job = crate::jobs::get(pool, job_id).await?;
    let rows: Vec<AttemptRow> = sqlx::query_as(
        r"
        --sql list attempts
        select attempt, worker, started_at, finished_at, outcome, error from (
            select * from job_attempts where job_id = $1 order by id desc limit $2
        ) latest
        order by id
        ",
    )
    .bind(job_id)
    .bind(MAX_ATTEMPTS_LISTED)
    .fetch_all(pool)
    .await
    .map_err(db)?;
    let mut attempts = rows
        .into_iter()
        .map(Attempt::try_from)
        .collect::<Result<Vec<_>>>()?;
    let running = Attempt::in_progress(&job)
        .filter(|current| attempts.iter().all(|a| a.started_at != current.started_at));
    attempts.extend(running);
    Ok(attempts)
}
