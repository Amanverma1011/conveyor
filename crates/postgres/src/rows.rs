//! Row types and their conversion into domain types. Keeping them separate from the
//! domain model means a schema change never leaks into `conveyor-core`.

use conveyor_core::{CoreError, CronSchedule, Job};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
pub(crate) struct JobRow {
    id: Uuid,
    queue: String,
    kind: String,
    payload: serde_json::Value,
    state: String,
    priority: i16,
    attempt: i32,
    max_attempts: i32,
    run_at: OffsetDateTime,
    timeout_secs: i32,
    idempotency_key: Option<String>,
    lease_token: Option<Uuid>,
    lease_expires_at: Option<OffsetDateTime>,
    locked_by: Option<String>,
    last_error: Option<String>,
    created_at: OffsetDateTime,
    started_at: Option<OffsetDateTime>,
    finished_at: Option<OffsetDateTime>,
}

impl TryFrom<JobRow> for Job {
    type Error = CoreError;

    fn try_from(row: JobRow) -> Result<Self, Self::Error> {
        Ok(Job {
            id: row.id,
            queue: row.queue,
            kind: row.kind,
            payload: row.payload,
            state: row.state.parse()?,
            priority: row.priority,
            attempt: row.attempt,
            max_attempts: row.max_attempts,
            run_at: row.run_at,
            timeout_secs: row.timeout_secs,
            idempotency_key: row.idempotency_key,
            lease_token: row.lease_token,
            lease_expires_at: row.lease_expires_at,
            locked_by: row.locked_by,
            last_error: row.last_error,
            created_at: row.created_at,
            started_at: row.started_at,
            finished_at: row.finished_at,
        })
    }
}

/// A freshly inserted job plus whether it is ready now, judged by the database
/// clock (the application clock may be skewed).
#[derive(sqlx::FromRow)]
pub(crate) struct InsertedRow {
    #[sqlx(flatten)]
    pub job: JobRow,
    pub ready: bool,
}

pub(crate) fn into_jobs(rows: Vec<JobRow>) -> Result<Vec<Job>, CoreError> {
    rows.into_iter().map(Job::try_from).collect()
}

#[derive(sqlx::FromRow)]
pub(crate) struct ScheduleRow {
    pub name: String,
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
    /// Normalized form the scheduler evaluates.
    pub cron: String,
    /// The client's expression; null on rows saved before migration 0002.
    pub cron_source: Option<String>,
    pub enabled: bool,
    pub next_run_at: OffsetDateTime,
    pub last_enqueued_at: Option<OffsetDateTime>,
}

impl From<ScheduleRow> for CronSchedule {
    fn from(row: ScheduleRow) -> Self {
        // legacy rows have no source expression; the stored form is all there is.
        let cron = match row.cron_source {
            Some(source) => source,
            None => row.cron,
        };
        CronSchedule {
            name: row.name,
            queue: row.queue,
            kind: row.kind,
            payload: row.payload,
            cron,
            enabled: row.enabled,
            next_run_at: row.next_run_at,
            last_enqueued_at: row.last_enqueued_at,
        }
    }
}
