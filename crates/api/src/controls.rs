//! Routes that act on a whole queue, kind or group instead of one job.

use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use conveyor_core::{
    GroupChange, GroupStats, JobStore, KindLimit, PauseTarget, QueueControls, QueueStats,
};
use garde::Validate;

use crate::AppState;
use crate::auth;
use crate::dto::LimitRequest;
use crate::error::ApiResult;

/// `/queues/{queue}/...`
type Queue = Result<Path<String>, PathRejection>;
/// `/queues/{queue}/kinds/{kind}/...`
type Kind = Result<Path<(String, String)>, PathRejection>;
/// `/queues/{queue}/groups/{group}/...`
type Group = Result<Path<(String, String)>, PathRejection>;

async fn queue_stats<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Queue,
) -> ApiResult<Json<QueueStats>> {
    let Path(queue) = path?;
    Ok(Json(state.store.stats(&queue).await?))
}

async fn group_stats<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<Json<GroupStats>> {
    let Path((queue, group)) = path?;
    Ok(Json(state.store.group_stats(&queue, &group).await?))
}

async fn cancel_group<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<Json<GroupChange>> {
    let Path((queue, group)) = path?;
    Ok(Json(state.store.cancel_group(&queue, &group).await?))
}

async fn retry_group<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<Json<GroupChange>> {
    let Path((queue, group)) = path?;
    Ok(Json(state.store.retry_group(&queue, &group).await?))
}

async fn pause_queue<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Queue,
) -> ApiResult<StatusCode> {
    let Path(queue) = path?;
    state.store.pause(&queue, &PauseTarget::Queue).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn pause_kind<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Kind,
) -> ApiResult<StatusCode> {
    let Path((queue, kind)) = path?;
    state.store.pause(&queue, &PauseTarget::Kind(kind)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn pause_group<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<StatusCode> {
    let Path((queue, group)) = path?;
    state
        .store
        .pause(&queue, &PauseTarget::Group(group))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn resume_queue<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Queue,
) -> ApiResult<StatusCode> {
    let Path(queue) = path?;
    state.store.resume(&queue, &PauseTarget::Queue).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn resume_kind<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Kind,
) -> ApiResult<StatusCode> {
    let Path((queue, kind)) = path?;
    state.store.resume(&queue, &PauseTarget::Kind(kind)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn resume_group<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<StatusCode> {
    let Path((queue, group)) = path?;
    state
        .store
        .resume(&queue, &PauseTarget::Group(group))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_controls<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Queue,
) -> ApiResult<Json<QueueControls>> {
    let Path(queue) = path?;
    Ok(Json(state.store.controls(&queue).await?))
}

async fn put_limit<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Kind,
    body: Result<Json<LimitRequest>, JsonRejection>,
) -> ApiResult<Json<KindLimit>> {
    let Path((queue, kind)) = path?;
    let Json(request) = body?;
    request.validate()?;
    let limit = request.into_limit(kind);
    Ok(Json(state.store.set_kind_limit(&queue, limit).await?))
}

async fn delete_limit<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Kind,
) -> ApiResult<StatusCode> {
    let Path((queue, kind)) = path?;
    state.store.clear_kind_limit(&queue, &kind).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Every route under `/queues/{queue}`. The queue is checked here, once for all of them.
pub fn routes<S: JobStore>() -> Router<AppState<S>> {
    let kind = Router::new()
        .route("/pause", post(pause_kind::<S>))
        .route("/resume", post(resume_kind::<S>))
        .route("/limits", put(put_limit::<S>).delete(delete_limit::<S>));
    let group = Router::new()
        .route("/stats", get(group_stats::<S>))
        .route("/cancel", post(cancel_group::<S>))
        .route("/retry", post(retry_group::<S>))
        .route("/pause", post(pause_group::<S>))
        .route("/resume", post(resume_group::<S>));
    Router::new()
        .route("/stats", get(queue_stats::<S>))
        .route("/controls", get(get_controls::<S>))
        .route("/pause", post(pause_queue::<S>))
        .route("/resume", post(resume_queue::<S>))
        .nest("/kinds/{kind}", kind)
        .nest("/groups/{group}", group)
        .route_layer(middleware::from_fn(auth::queue_in_path))
}
