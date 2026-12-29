//! HTTP API for conveyor.
//!
//! The router is generic over [`JobStore`], so tests and alternative backends plug
//! in without touching a handler. Cross-cutting concerns live in layers: request
//! ids, tracing, body size limit, timeout and authentication. Every `/v1` route sits in
//! the group of the role it needs.

mod auth;
mod bucket;
mod controls;
mod dto;
mod error;
mod keys;
mod routes;
mod schedules;
mod ui;
pub mod ws;

pub use auth::{Access, AuthMode, Caller};
pub use dto::ScheduleRequest;
pub use error::{ApiError, ApiResult};
pub use keys::new_secret;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::{HeaderName, StatusCode};
use axum::middleware;
use axum::routing::{delete, get, post, put};
use conveyor_core::{JobStore, KeyStore, OperatorStore, Role};
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

/// Largest request body accepted. Payloads are capped at 256 KiB by the domain;
/// this leaves room for the envelope and rejects abuse before parsing.
const MAX_BODY_BYTES: usize = 512 * 1024;
/// Largest batch enqueue request.
const MAX_BATCH_BODY_BYTES: usize = 8 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Everything the API needs from its store.
pub trait ApiStore: JobStore + KeyStore + OperatorStore {}

impl<S: JobStore + KeyStore + OperatorStore> ApiStore for S {}

pub struct AppState<S> {
    pub store: Arc<S>,
    /// Numbers the dashboard shows, shared by everyone who looks.
    monitor: ui::Monitor,
    /// Who may call `/v1/*`.
    pub access: Access,
    /// WebSocket worker sessions on this replica.
    pub sockets: ws::WorkerSockets,
}

impl<S> AppState<S> {
    pub fn new(store: Arc<S>, access: Access, sockets: ws::WorkerSockets) -> Self {
        Self {
            store,
            monitor: ui::Monitor::default(),
            access,
            sockets,
        }
    }
}

// manual impl: `#[derive(Clone)]` would demand `S: Clone`, but only the Arc is cloned.
impl<S> Clone for AppState<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            monitor: self.monitor.clone(),
            access: self.access.clone(),
            sockets: self.sockets.clone(),
        }
    }
}

/// Routes for `role`; admins may use them too.
fn for_role<S: ApiStore>(role: Role, routes: Router<AppState<S>>) -> Router<AppState<S>> {
    routes.route_layer(middleware::from_fn_with_state(role, auth::needs))
}

fn v1<S: ApiStore>(state: &AppState<S>) -> Router<AppState<S>> {
    let producer = Router::new()
        .route("/jobs", post(routes::enqueue::<S>))
        .route(
            "/jobs/batch",
            post(routes::enqueue_batch::<S>).layer(DefaultBodyLimit::max(MAX_BATCH_BODY_BYTES)),
        )
        .route("/jobs/{id}", get(routes::get_job::<S>))
        .route("/jobs/{id}/attempts", get(routes::list_attempts::<S>));
    let worker = Router::new().route("/workers/connect", get(ws::connect::<S>));
    let admin = Router::new()
        .route("/jobs", get(routes::list_jobs::<S>))
        .route("/jobs/{id}/cancel", post(routes::cancel_job::<S>))
        .route("/jobs/{id}/retry", post(routes::retry_job::<S>))
        .nest("/queues/{queue}", controls::routes::<S>())
        .route("/schedules", get(schedules::list::<S>))
        .route(
            "/schedules/{name}",
            put(schedules::put::<S>).delete(schedules::delete::<S>),
        )
        .route("/schedules/{name}/pause", post(schedules::pause::<S>))
        .route("/schedules/{name}/resume", post(schedules::resume::<S>))
        .route("/schedules/{name}/run", post(schedules::run::<S>))
        .route("/keys", post(keys::create::<S>).get(keys::list::<S>))
        .route("/keys/{id}", delete(keys::revoke::<S>));
    for_role(Role::Producer, producer)
        .merge(for_role(Role::Worker, worker))
        .merge(for_role(Role::Admin, admin))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::authenticate::<S>,
        ))
}

pub fn router<S: ApiStore>(state: AppState<S>) -> Router {
    let request_id = HeaderName::from_static("x-request-id");

    Router::new()
        .nest("/v1", v1(&state))
        .merge(ui::routes(&state))
        .route("/healthz", get(routes::healthz))
        .route("/readyz", get(routes::readyz::<S>))
        .with_state(state)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            REQUEST_TIMEOUT,
        ))
        .layer(TraceLayer::new_for_http())
        .layer(PropagateRequestIdLayer::new(request_id.clone()))
        .layer(SetRequestIdLayer::new(request_id, MakeRequestUuid))
}
