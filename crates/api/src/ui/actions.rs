//! What the dashboard's buttons do. Each answers with a redirect to a page that says what
//! happened, so reloading that page does not repeat the action.

use askama::Template;
use axum::Form;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::{Html, Redirect};
use conveyor_core::{CoreError, DeadAction, DeadJobs, JobState, PauseTarget};
use serde::Deserialize;
use uuid::Uuid;

use super::page::Param;
use super::{UiError, format, render};
use crate::auth::Caller;
use crate::error::ApiError;
use crate::routes::visible_job;
use crate::schedules::check_visible;
use crate::{ApiStore, AppState};

type Done = Result<Redirect, UiError>;

pub(super) async fn retry_job<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    id: Param<Uuid>,
) -> Done {
    let Path(id) = id?;
    visible_job(state.store.as_ref(), &caller, id).await?;
    state.store.requeue_dead(id).await?;
    Ok(Redirect::to(&format!("/ui/jobs/{id}?done=retried&n=1")))
}

pub(super) async fn cancel_job<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    id: Param<Uuid>,
) -> Done {
    let Path(id) = id?;
    visible_job(state.store.as_ref(), &caller, id).await?;
    let done = match state.store.cancel(id).await?.state {
        JobState::Running => "stopping",
        _ => "cancelled&n=1",
    };
    Ok(Redirect::to(&format!("/ui/jobs/{id}?done={done}")))
}

/// Dead jobs to change, from the list or from the confirmation.
struct Selection {
    jobs: DeadJobs,
    action: DeadAction,
}

impl Selection {
    /// Read by hand: a form repeats `id` once per checkbox, which the form extractor
    /// cannot put into a list.
    fn parse(form: &[u8], caller: &Caller) -> Result<Self, ApiError> {
        let mut jobs = DeadJobs {
            queue: String::new(),
            kind: None,
            group_key: None,
            ids: None,
        };
        let (mut ids, mut all, mut action) = (Vec::new(), false, None);
        for (name, value) in url::form_urlencoded::parse(form) {
            let given = || (!value.is_empty()).then(|| value.to_string());
            match name.as_ref() {
                "queue" => jobs.queue = value.into_owned(),
                "kind" => jobs.kind = given(),
                "group" => jobs.group_key = given(),
                "id" => ids.push(
                    value
                        .parse()
                        .map_err(|_| ApiError::bad_request("`id` is not a job id"))?,
                ),
                "all" => all = true,
                "action" if value == "retry" => action = Some(DeadAction::Retry),
                "action" if value == "cancel" => action = Some(DeadAction::Cancel),
                other => return Err(ApiError::bad_request(format!("unexpected field `{other}`"))),
            }
        }
        caller.check_queue(&jobs.queue)?;
        jobs.ids = (!all).then_some(ids);
        let action = action.ok_or_else(|| ApiError::bad_request("no action"))?;
        jobs.validate()?;
        Ok(Self { jobs, action })
    }

    /// The list the jobs were picked from.
    fn list(&self) -> String {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query.append_pair("queue", &self.jobs.queue);
        query.append_pair("state", "dead");
        for (name, value) in [("kind", &self.jobs.kind), ("group", &self.jobs.group_key)] {
            if let Some(value) = value {
                query.append_pair(name, value);
            }
        }
        format!("/ui/jobs?{}", query.finish())
    }
}

#[derive(Template)]
#[template(path = "confirm.html")]
struct Confirm<'a> {
    jobs: &'a DeadJobs,
    retry: bool,
    count: u64,
    count_text: String,
    /// There are more than one call changes.
    capped: bool,
    back: String,
}

pub(super) async fn confirm_dead<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    form: Bytes,
) -> Result<Html<String>, UiError> {
    let selection = Selection::parse(&form, &caller)?;
    let found = state.store.count_dead(&selection.jobs).await?;
    let count = found.min(DeadJobs::MAX_CHANGED.into());
    Ok(Html(render(&Confirm {
        jobs: &selection.jobs,
        retry: selection.action == DeadAction::Retry,
        count,
        count_text: format::count(i64::try_from(count).map_err(ApiError::internal)?),
        capped: found > count,
        back: selection.list(),
    })?))
}

pub(super) async fn change_dead<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    form: Bytes,
) -> Done {
    let selection = Selection::parse(&form, &caller)?;
    let change = state
        .store
        .change_dead(&selection.jobs, selection.action)
        .await?;
    let done = match selection.action {
        DeadAction::Retry => "retried",
        DeadAction::Cancel => "cancelled",
    };
    let (list, n, more) = (selection.list(), change.changed, change.more);
    Ok(Redirect::to(&format!(
        "{list}&done={done}&n={n}&more={more}"
    )))
}

/// What to pause or resume in a queue.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    scope: Scope,
    #[serde(default)]
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Scope {
    Queue,
    Kind,
    Group,
}

impl From<Target> for PauseTarget {
    fn from(target: Target) -> Self {
        match target.scope {
            Scope::Queue => Self::Queue,
            Scope::Kind => Self::Kind(target.name),
            Scope::Group => Self::Group(target.name),
        }
    }
}

pub(super) async fn pause<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    queue: Param<String>,
    Form(target): Form<Target>,
) -> Done {
    let Path(queue) = queue?;
    caller.check_queue(&queue)?;
    state.store.pause(&queue, &target.into()).await?;
    Ok(Redirect::to(&format!("/ui/queues/{queue}?done=paused")))
}

pub(super) async fn resume<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    queue: Param<String>,
    Form(target): Form<Target>,
) -> Done {
    let Path(queue) = queue?;
    caller.check_queue(&queue)?;
    state.store.resume(&queue, &target.into()).await?;
    Ok(Redirect::to(&format!("/ui/queues/{queue}?done=resumed")))
}

pub(super) async fn schedule<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    path: Param<(String, String)>,
) -> Done {
    let Path((name, action)) = path?;
    let store = state.store.as_ref();
    check_visible(store, &caller, &name).await?;
    let done = match action.as_str() {
        "pause" => {
            store.enable_schedule(&name, false).await?;
            "paused"
        }
        "resume" => {
            store.enable_schedule(&name, true).await?;
            "resumed"
        }
        "run" => {
            store.run_schedule(&name).await?;
            "run"
        }
        _ => return Err(CoreError::NotFound.into()),
    };
    Ok(Redirect::to(&format!("/ui/schedules?done={done}")))
}
