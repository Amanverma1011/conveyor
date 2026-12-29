//! Which page a URL names, and how a page is put together.

use std::hash::{DefaultHasher, Hash, Hasher};

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::Uri;
use axum::response::Html;
use conveyor_core::CoreError;
use serde::Deserialize;
use uuid::Uuid;

use super::jobs::JobsQuery;
use super::{UiError, format, jobs, overview, queue, render, schedules};
use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::{ApiStore, AppState};

pub(super) enum Page {
    Overview,
    Queue(String),
    Jobs(JobsQuery),
    Job(Uuid),
    Schedules,
}

/// A page before it is put into the layout.
pub(super) struct View {
    pub title: String,
    /// Forms and the like, which must not change while someone fills them in.
    pub fixed: String,
    /// The part that is sent again when it changes.
    pub live: String,
}

impl Page {
    pub(super) fn parse(uri: &Uri) -> ApiResult<Self> {
        let path: Vec<&str> = uri.path().trim_matches('/').split('/').collect();
        match path.as_slice() {
            ["ui"] => Ok(Self::Overview),
            ["ui", "queues", queue] => Ok(Self::Queue((*queue).to_owned())),
            ["ui", "jobs"] => Ok(Self::Jobs(JobsQuery::parse(uri)?)),
            ["ui", "jobs", id] => {
                let id = id.parse().map_err(|_| CoreError::NotFound)?;
                Ok(Self::Job(id))
            }
            ["ui", "schedules"] => Ok(Self::Schedules),
            _ => Err(CoreError::NotFound.into()),
        }
    }

    pub(super) async fn view<S: ApiStore>(
        &self,
        state: &AppState<S>,
        caller: &Caller,
    ) -> ApiResult<View> {
        match self {
            Self::Overview => overview::view(state, caller).await,
            Self::Queue(queue) => queue::view(state, caller, queue).await,
            Self::Jobs(query) => jobs::list(state, caller, query).await,
            Self::Job(id) => jobs::detail(state, caller, *id).await,
            Self::Schedules => schedules::view(state, caller).await,
        }
    }

    fn section(&self) -> &'static str {
        match self {
            Self::Overview | Self::Queue(_) => "queues",
            Self::Jobs(_) | Self::Job(_) => "jobs",
            Self::Schedules => "schedules",
        }
    }
}

/// Changes whenever the content does.
pub(super) fn version(content: &str) -> String {
    let mut hasher = DefaultHasher::new();
    content.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// What an action did, passed on in the URL of the page that follows it.
#[derive(Default, Deserialize)]
pub(super) struct Notice {
    #[serde(default)]
    done: Option<String>,
    #[serde(default)]
    n: Option<i64>,
    #[serde(default)]
    more: bool,
}

impl Notice {
    /// Only these texts: a link cannot make the dashboard say something else.
    fn text(&self) -> Option<String> {
        let jobs = |n: i64| {
            let noun = if n == 1 { "job" } else { "jobs" };
            format!("{} {noun}", format::count(n))
        };
        let mut text = match (self.done.as_deref()?, self.n) {
            ("retried", Some(n)) => format!("Queued {} again.", jobs(n)),
            ("cancelled", Some(n)) => format!("Cancelled {}.", jobs(n)),
            ("stopping", _) => {
                "The worker will stop this job at its next heartbeat, within a few seconds."
                    .to_owned()
            }
            ("paused", _) => "Paused. Jobs already running go on.".to_owned(),
            ("resumed", _) => "Resumed.".to_owned(),
            ("run", _) => "Queued one job now.".to_owned(),
            _ => return None,
        };
        if self.more {
            text.push_str(" There are more: repeat the action for the rest.");
        }
        Some(text)
    }
}

#[derive(Template)]
#[template(path = "layout.html")]
struct Layout<'a> {
    title: &'a str,
    section: &'static str,
    notice: Option<String>,
    fixed: &'a str,
    live: &'a str,
    /// The page the live connection asks for.
    address: &'a str,
    version: String,
    login: bool,
}

pub(super) async fn show<S: ApiStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    uri: Uri,
    Query(notice): Query<Notice>,
) -> Result<Html<String>, UiError> {
    let page = Page::parse(&uri)?;
    let view = page.view(&state, &caller).await?;
    let html = render(&Layout {
        title: &view.title,
        section: page.section(),
        notice: notice.text(),
        fixed: &view.fixed,
        live: &view.live,
        address: uri
            .path_and_query()
            .map_or("/ui", |address| address.as_str()),
        version: version(&view.live),
        login: !state.access.is_open(),
    })?;
    Ok(Html(html))
}

/// A path parameter of the dashboard's forms.
pub(super) type Param<T> = Result<Path<T>, axum::extract::rejection::PathRejection>;

impl From<axum::extract::rejection::FormRejection> for ApiError {
    fn from(rejection: axum::extract::rejection::FormRejection) -> Self {
        Self::bad_request(rejection.body_text())
    }
}
