//! The dashboard: HTML rendered here from templates that are compiled into the binary.
//!
//! Every page has a part that changes while it is open. The page is sent with that part
//! filled in, and [`live`] sends it again whenever it changes, at most once a second. The
//! server always renders from what is in the database at that moment, so an update can
//! never miss a change that was committed late, as following a "last seen" mark would.

mod actions;
mod format;
mod jobs;
mod live;
mod login;
mod monitor;
mod overview;
mod page;
mod queue;
mod schedules;

use askama::Template;
use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use conveyor_core::Role;

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::{ApiStore, AppState};

pub(crate) use monitor::Monitor;

const CSS: &str = include_str!("../../assets/app.css");
const JS: &str = include_str!("../../assets/app.js");

/// Nothing may be loaded from elsewhere, no inline script runs, and no other site can
/// frame the dashboard.
const CONTENT_POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
     img-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; \
     base-uri 'none'";

pub(crate) fn routes<S: ApiStore>(state: &AppState<S>) -> Router<AppState<S>> {
    let pages = Router::new()
        .route("/ui", get(page::show::<S>))
        .route("/ui/queues/{queue}", get(page::show::<S>))
        .route("/ui/jobs", get(page::show::<S>))
        .route("/ui/jobs/{id}", get(page::show::<S>))
        .route("/ui/schedules", get(page::show::<S>))
        .route("/ui/live", get(live::connect::<S>))
        .route("/ui/jobs/{id}/retry", post(actions::retry_job::<S>))
        .route("/ui/jobs/{id}/cancel", post(actions::cancel_job::<S>))
        .route("/ui/dead/confirm", post(actions::confirm_dead::<S>))
        .route("/ui/dead", post(actions::change_dead::<S>))
        .route("/ui/queues/{queue}/pause", post(actions::pause::<S>))
        .route("/ui/queues/{queue}/resume", post(actions::resume::<S>))
        .route(
            "/ui/schedules/{name}/{action}",
            post(actions::schedule::<S>),
        )
        .route("/ui/logout", post(login::logout::<S>))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_admin::<S>,
        ));
    Router::new()
        .merge(pages)
        .route("/ui/login", get(login::form::<S>).post(login::submit::<S>))
        .route("/ui/app.css", get(|| async { asset("text/css", CSS) }))
        .route("/ui/app.js", get(|| async { asset("text/javascript", JS) }))
        .route_layer(middleware::from_fn(guard))
}

fn asset(kind: &'static str, content: &'static str) -> impl IntoResponse {
    let headers = [
        (header::CONTENT_TYPE, kind),
        // checked again after a deploy, without a version in the name
        (header::CACHE_CONTROL, "public, max-age=300"),
    ];
    (headers, content)
}

/// Rules for every dashboard route: forms and live connections only from the dashboard
/// itself, and headers that limit what a page can do.
async fn guard(request: Request, next: Next) -> Response {
    let changes = request.method() != Method::GET && request.method() != Method::HEAD;
    let upgrades = request.headers().contains_key(header::UPGRADE);
    if (changes || upgrades) && !same_origin(request.headers()) {
        return UiError::from(ApiError::forbidden("the request came from another site"))
            .into_response();
    }
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    for (name, value) in [
        (header::CONTENT_SECURITY_POLICY, CONTENT_POLICY),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "same-origin"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    headers
        .entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    response
}

/// Whether the browser says that the dashboard itself sent the request. The session
/// cookie is `SameSite=Strict` already; this also covers sites on a sibling domain.
fn same_origin(headers: &HeaderMap) -> bool {
    let text = |name: HeaderName| headers.get(name).and_then(|v| v.to_str().ok());
    let Some(origin) = text(header::ORIGIN).and_then(|origin| origin.parse::<Uri>().ok()) else {
        return false;
    };
    origin.authority().map(ToString::to_string).as_deref() == text(header::HOST)
}

/// Passes the logged-in admin on as the [`Caller`], or sends the browser to the login.
async fn require_admin<S: ApiStore>(
    State(state): State<AppState<S>>,
    mut request: Request,
    next: Next,
) -> Result<Response, UiError> {
    let Some(caller) = login::caller(&state, request.headers()).await? else {
        return Ok(Redirect::to("/ui/login").into_response());
    };
    caller.check_role(Role::Admin)?;
    request.extensions_mut().insert::<Caller>(caller);
    Ok(next.run(request).await)
}

/// An error as a page.
#[derive(Debug)]
struct UiError(ApiError);

impl<E: Into<ApiError>> From<E> for UiError {
    fn from(error: E) -> Self {
        Self(error.into())
    }
}

#[derive(Template)]
#[template(path = "error.html")]
struct ErrorPage<'a> {
    status: StatusCode,
    message: &'a str,
}

impl IntoResponse for UiError {
    fn into_response(self) -> Response {
        let status = self.0.status();
        let page = ErrorPage {
            status,
            message: self.0.message(),
        };
        match page.render() {
            Ok(html) => (status, Html(html)).into_response(),
            Err(error) => ApiError::internal(error).into_response(),
        }
    }
}

fn render(template: &impl Template) -> ApiResult<String> {
    template.render().map_err(ApiError::internal)
}
