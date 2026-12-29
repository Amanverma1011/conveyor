//! Row types and their conversion into domain types. Keeping them separate from the
//! domain model means a schema change never leaks into `conveyor-core`.

use conveyor_core::{CoreError, CronSchedule, Job};
use time::OffsetDateTime;
use uuid::Uuid;

/// The columns of [`JobRow`], optionally qualified (`job_columns!("j.")`). Queries name
/// them instead of using `*`: a migration that adds a column would change the result
/// of `*`, and Postgres then rejects the statements that running replicas prepared.
macro_rules! job_columns {
    () => {
        job_columns!("")
    };
    ($t:literal) => {
        concat!(
            $t,
            "id, ",
            $t,
            "queue, ",
            $t,
            "kind, ",
            $t,
            "payload, ",
            $t,
            "state, ",
            $t,
            "priority, ",
            $t,
            "attempt, ",
            $t,
            "max_attempts, ",
            $t,
            "run_at, ",
            $t,
            "timeout_secs, ",
            $t,
            "idempotency_key, ",
            $t,
            "lease_token, ",
            $t,
            "lease_expires_at, ",
            $t,
            "locked_by, ",
            $t,
            "last_error, ",
            $t,
            "created_at, ",
            $t,
            "started_at, ",
            $t,
            "finished_at, ",
            $t,
            "request_fingerprint, ",
            $t,
            "cancel_requested_at, ",
            $t,
            "group_key",
        )
    };
}
pub(crate) use job_columns;

#[derive(Clone, sqlx::FromRow)]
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
    pub(crate) request_fingerprint: Option<String>,
    cancel_requested_at: Option<OffsetDateTime>,
    group_key: Option<String>,
}

impl JobRow {
    /// Queue and idempotency key, which identify a repeated request.
    pub(crate) fn key(&self) -> Option<(String, String)> {
        let key = self.idempotency_key.clone()?;
        Some((self.queue.clone(), key))
    }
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
            group_key: row.group_key,
            lease_token: row.lease_token,
            lease_expires_at: row.lease_expires_at,
            locked_by: row.locked_by,
            last_error: row.last_error,
            created_at: row.created_at,
            started_at: row.started_at,
            finished_at: row.finished_at,
            cancel_requested_at: row.cancel_requested_at,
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

/// The columns of [`ScheduleRow`], named for the same reason as [`job_columns`].
macro_rules! schedule_columns {
    () => {
        "name, queue, kind, payload, cron, cron_source, timezone, priority, max_attempts, timeout_secs, jitter_secs, enabled, next_run_at, last_enqueued_at"
    };
}
pub(crate) use schedule_columns;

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
    pub timezone: String,
    pub priority: i16,
    pub max_attempts: i32,
    pub timeout_secs: i32,
    pub jitter_secs: i16,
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
            timezone: row.timezone,
            priority: row.priority,
            max_attempts: row.max_attempts,
            timeout_secs: row.timeout_secs,
            jitter_secs: row.jitter_secs,
            enabled: row.enabled,
            next_run_at: row.next_run_at,
            last_enqueued_at: row.last_enqueued_at,
        }
    }
}
