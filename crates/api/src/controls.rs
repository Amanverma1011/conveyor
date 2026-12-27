//! Routes that act on a whole queue, kind or group instead of one job.

use axum::Json;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use conveyor_core::{GroupChange, GroupStats, JobStore};

use crate::AppState;
use crate::error::ApiResult;

/// `/queues/{queue}/groups/{group}/...`
type Group = Result<Path<(String, String)>, PathRejection>;

pub async fn group_stats<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<Json<GroupStats>> {
    let Path((queue, group)) = path?;
    Ok(Json(state.store.group_stats(&queue, &group).await?))
}

pub async fn cancel_group<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<Json<GroupChange>> {
    let Path((queue, group)) = path?;
    Ok(Json(state.store.cancel_group(&queue, &group).await?))
}

pub async fn retry_group<S: JobStore>(
    State(state): State<AppState<S>>,
    path: Group,
) -> ApiResult<Json<GroupChange>> {
    let Path((queue, group)) = path?;
    Ok(Json(state.store.retry_group(&queue, &group).await?))
}
