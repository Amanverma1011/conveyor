//! Searching jobs, and one job with its attempts.

use askama::Template;
use axum::extract::Query;
use axum::http::Uri;
use conveyor_core::{Attempt, CoreError, Cursor, Job, JobState, ListFilter};
use serde::Deserialize;
use uuid::Uuid;

use super::page::View;
use super::{format, render};
use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::routes::visible_job;
use crate::{ApiStore, AppState};

const PAGE: u32 = 50;
/// Longest error shown in the list. The job's page has all of it.
const SHORT_ERROR: usize = 160;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(super) struct JobsQuery {
    pub queue: String,
    pub state: String,
    pub kind: String,
    pub group: String,
    pub before: String,
}

/// An empty form field means "any".
fn given(field: &str) -> Option<String> {
    let field = field.trim();
    (!field.is_empty()).then(|| field.to_owned())
}

impl JobsQuery {
    pub(super) fn parse(uri: &Uri) -> ApiResult<Self> {
        let Query(query) = Query::<Self>::try_from_uri(uri)?;
        Ok(query)
    }

    fn filter(&self) -> ApiResult<ListFilter> {
        Ok(ListFilter {
            queue: given(&self.queue),
            state: given(&self.state)
                .map(|s| s.parse())
                .transpose()
                .map_err(CoreError::from)?,
            group_key: given(&self.group),
            kind: given(&self.kind),
            before: given(&self.before).map(|b| b.parse()).transpose()?,
            limit: PAGE,
        })
    }
}

struct Row {
    id: Uuid,
    state: JobState,
    kind: String,
    queue: String,
    group: Option<String>,
    attempts: String,
    created: String,
    error: Option<String>,
}

impl From<&Job> for Row {
    fn from(job: &Job) -> Self {
        Self {
            id: job.id,
            state: job.state,
            kind: job.kind.clone(),
            queue: job.queue.clone(),
            group: job.group_key.clone(),
            attempts: format!("{} of {}", job.attempt, job.max_attempts),
            created: format::time(job.created_at),
            error: job
                .last_error
                .as_deref()
                .map(|error| format::shorten(error, SHORT_ERROR)),
        }
    }
}

#[derive(Template)]
#[template(path = "jobs_head.html")]
struct Head<'a> {
    query: &'a JobsQuery,
    states: [JobState; 5],
    queues: Vec<String>,
}

#[derive(Template)]
#[template(path = "jobs.html")]
struct Jobs<'a> {
    query: &'a JobsQuery,
    /// Why nothing was searched.
    hint: Option<&'static str>,
    rows: Vec<Row>,
    next: Option<String>,
    /// Dead jobs of one queue can be picked and changed together.
    pick: bool,
}

pub(super) async fn list<S: ApiStore>(
    state: &AppState<S>,
    caller: &Caller,
    query: &JobsQuery,
) -> ApiResult<View> {
    let filter = query.filter()?;
    let store = state.store.as_ref();
    let mut queues = store.queues().await?;
    queues.retain(|queue| caller.may_use(queue));
    let hint = match &filter.queue {
        Some(queue) => {
            caller.check_queue(queue)?;
            None
        }
        None if filter.kind.is_some() || filter.group_key.is_some() => {
            Some("Kind and group belong to a queue: choose one.")
        }
        None if !caller.sees_all_queues() => Some("Choose a queue."),
        None => None,
    };
    let pick = filter.queue.is_some() && filter.state == Some(JobState::Dead);
    let jobs = if hint.is_none() {
        store.list(filter).await?
    } else {
        Vec::new()
    };
    let next = (jobs.len() == PAGE as usize)
        .then(|| jobs.last().map(|job| Cursor::from(job).to_string()))
        .flatten();
    let head = Head {
        query,
        states: JobState::ALL,
        queues,
    };
    let list = Jobs {
        query,
        hint,
        rows: jobs.iter().map(Row::from).collect(),
        next,
        pick,
    };
    Ok(View {
        title: "Jobs".to_owned(),
        fixed: render(&head)?,
        live: render(&list)?,
    })
}

struct AttemptRow {
    attempt: i32,
    worker: String,
    started: String,
    took: String,
    outcome: String,
    error: Option<String>,
}

impl From<Attempt> for AttemptRow {
    fn from(attempt: Attempt) -> Self {
        let dash = || "–".to_owned();
        let took = attempt
            .started_at
            .zip(attempt.finished_at)
            .map(|(from, to)| format::duration((to - from).as_seconds_f64()));
        Self {
            attempt: attempt.attempt,
            worker: attempt.worker.unwrap_or_else(dash),
            started: attempt.started_at.map_or_else(dash, format::time),
            took: took.unwrap_or_else(dash),
            outcome: attempt.outcome.map_or_else(
                || "running".to_owned(),
                |outcome| outcome.as_str().to_owned(),
            ),
            error: attempt.error,
        }
    }
}

#[derive(Template)]
#[template(path = "job.html")]
struct Detail<'a> {
    job: &'a Job,
    payload: String,
    created: String,
    run_at: String,
    finished: Option<String>,
    stopping: bool,
    attempts: Vec<AttemptRow>,
}

pub(super) async fn detail<S: ApiStore>(
    state: &AppState<S>,
    caller: &Caller,
    id: Uuid,
) -> ApiResult<View> {
    let store = state.store.as_ref();
    let job = visible_job(store, caller, id).await?;
    let attempts = store.attempts(id).await?;
    let detail = Detail {
        payload: serde_json::to_string_pretty(&job.payload).map_err(ApiError::internal)?,
        created: format::time(job.created_at),
        run_at: format::time(job.run_at),
        finished: job.finished_at.map(format::time),
        stopping: job.state == JobState::Running && job.cancel_requested_at.is_some(),
        // the newest first: that is the one people come for
        attempts: attempts.into_iter().rev().map(AttemptRow::from).collect(),
        job: &job,
    };
    Ok(View {
        title: format!("Job {}", job.kind),
        fixed: String::new(),
        live: render(&detail)?,
    })
}
