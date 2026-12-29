//! Cron schedules. A key limited to queues sees and changes only the schedules of those
//! queues.

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use conveyor_core::{CoreError, CronSchedule, JobStore};
use garde::Validate;

use crate::AppState;
use crate::auth::Caller;
use crate::dto::ScheduleRequest;
use crate::error::{ApiError, ApiResult};

pub(crate) async fn list<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
) -> ApiResult<Json<Vec<CronSchedule>>> {
    let mut schedules = state.store.list_schedules().await?;
    schedules.retain(|schedule| caller.may_use(&schedule.queue));
    Ok(Json(schedules))
}

pub(crate) async fn put<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    name: Result<Path<String>, PathRejection>,
    body: Result<Json<ScheduleRequest>, JsonRejection>,
) -> ApiResult<Json<CronSchedule>> {
    let Path(name) = name?;
    let Json(request) = body?;
    request.validate()?;
    caller.check_queue(&request.queue)?;
    // names are shared by all queues, so a limited key could otherwise take over the
    // schedule of a queue it may not use
    match state.store.get_schedule(&name).await {
        Ok(existing) if !caller.may_use(&existing.queue) => {
            return Err(ApiError::forbidden(format!(
                "schedule `{name}` belongs to a queue this key may not use"
            )));
        }
        Ok(_) | Err(CoreError::NotFound) => {}
        Err(error) => return Err(error.into()),
    }
    Ok(Json(
        state
            .store
            .upsert_schedule(request.into_schedule(name))
            .await?,
    ))
}

pub(crate) async fn delete<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    name: Result<Path<String>, PathRejection>,
) -> ApiResult<StatusCode> {
    let Path(name) = name?;
    if !caller.may_use(&state.store.get_schedule(&name).await?.queue) {
        return Err(CoreError::NotFound.into());
    }
    state.store.delete_schedule(&name).await?;
    Ok(StatusCode::NO_CONTENT)
}
