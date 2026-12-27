//! HTTP API for conveyor.
//!
//! The router is generic over [`JobStore`], so tests and alternative backends plug
//! in without touching a handler. Cross-cutting concerns live in layers: request
//! ids, tracing, body size limit, timeout and bearer-token auth.

mod controls;
mod dto;
mod error;
mod routes;
pub mod ws;

pub use dto::{BatchReply, BatchRequest, EnqueueRequest, JobPage, JobView, ScheduleRequest};
pub use error::{ApiError, ApiResult};

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderName, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use conveyor_core::JobStore;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

/// Largest request body accepted. Payloads are capped at 256 KiB by the domain;
/// this leaves room for the envelope and rejects abuse before parsing.
const MAX_BODY_BYTES: usize = 512 * 1024;
/// Largest batch enqueue request.
const MAX_BATCH_BODY_BYTES: usize = 8 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub struct AppState<S> {
    pub store: Arc<S>,
    /// Required bearer token for `/v1/*`. `None` disables auth (local dev only).
    pub api_token: Option<Arc<str>>,
    /// WebSocket worker sessions on this replica.
    pub sockets: ws::WorkerSockets,
}

// manual impl: `#[derive(Clone)]` would demand `S: Clone`, but only the Arc is cloned.
impl<S> Clone for AppState<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            api_token: self.api_token.clone(),
            sockets: self.sockets.clone(),
        }
    }
}

pub fn router<S: JobStore>(state: AppState<S>) -> Router {
    let request_id = HeaderName::from_static("x-request-id");

    let v1 = Router::new()
        .route(
            "/jobs",
            post(routes::enqueue::<S>).get(routes::list_jobs::<S>),
        )
        .route(
            "/jobs/batch",
            post(routes::enqueue_batch::<S>).layer(DefaultBodyLimit::max(MAX_BATCH_BODY_BYTES)),
        )
        .route("/jobs/{id}", get(routes::get_job::<S>))
        .route("/jobs/{id}/attempts", get(routes::list_attempts::<S>))
        .route("/jobs/{id}/cancel", post(routes::cancel_job::<S>))
        .route("/jobs/{id}/retry", post(routes::retry_job::<S>))
        .route("/queues/{queue}/stats", get(routes::queue_stats::<S>))
        .route(
            "/queues/{queue}/groups/{group}/stats",
            get(controls::group_stats::<S>),
        )
        .route(
            "/queues/{queue}/groups/{group}/cancel",
            post(controls::cancel_group::<S>),
        )
        .route(
            "/queues/{queue}/groups/{group}/retry",
            post(controls::retry_group::<S>),
        )
        .route("/schedules", get(routes::list_schedules::<S>))
        .route("/workers/connect", get(ws::connect::<S>))
        .route(
            "/schedules/{name}",
            put(routes::put_schedule::<S>).delete(routes::delete_schedule::<S>),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_token::<S>,
        ));

    Router::new()
        .nest("/v1", v1)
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

async fn require_token<S: JobStore>(
    State(state): State<AppState<S>>,
    request: Request,
    next: Next,
) -> Response {
    let Some(expected) = state.api_token.as_deref() else {
        return next.run(request).await;
    };
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    match presented {
        Some(token) if constant_time_eq(token.as_bytes(), expected.as_bytes()) => {
            next.run(request).await
        }
        _ => ApiError::unauthorized().into_response(),
    }
}

/// Compares secrets without an early exit, so response timing does not reveal how
/// many leading bytes of a guess were right.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::constant_time_eq;

    #[test]
    fn constant_time_eq_matches_only_equal_inputs() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secret2"));
        assert!(!constant_time_eq(b"", b"x"));
    }
}
