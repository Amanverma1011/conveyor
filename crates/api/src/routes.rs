use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use conveyor_core::{CronSchedule, Cursor, JobState, JobStore, ListFilter, QueueStats};
use garde::Validate;
use uuid::Uuid;

use crate::AppState;
use crate::dto::{
    AttemptList, BatchItem, BatchReply, BatchRequest, EnqueueRequest, JobPage, JobView, ListQuery,
    ScheduleRequest,
};
use crate::error::{ApiError, ApiResult};

const DEFAULT_PAGE: u32 = 50;

pub async fn enqueue<S: JobStore>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
    body: Result<Json<EnqueueRequest>, JsonRejection>,
) -> ApiResult<Response> {
    let Json(request) = body?;
    request.validate()?;
    let header_key = headers
        .get("idempotency-key")
        .map(|v| {
            v.to_str()
                .map(str::to_owned)
                .map_err(|_| ApiError::bad_request("Idempotency-Key must be ASCII"))
        })
        .transpose()?;
    let outcome = state
        .store
        .enqueue(request.into_new_job(header_key)?)
        .await?;

    let replayed = outcome.is_duplicate();
    let job = JobView::from(outcome.into_job());
    let location = HeaderValue::from_str(&format!("/v1/jobs/{}", job.id)).ok();
    let mut response = if replayed {
        let mut r = (StatusCode::OK, Json(job)).into_response();
        r.headers_mut()
            .insert("idempotent-replayed", HeaderValue::from_static("true"));
        r
    } else {
        (StatusCode::CREATED, Json(job)).into_response()
    };
    if let Some(location) = location {
        response.headers_mut().insert(header::LOCATION, location);
    }
    Ok(response)
}

pub async fn enqueue_batch<S: JobStore>(
    State(state): State<AppState<S>>,
    body: Result<Json<BatchRequest>, JsonRejection>,
) -> ApiResult<Json<BatchReply>> {
    let Json(request) = body?;
    request.validate()?;
    let jobs = request
        .jobs
        .into_iter()
        .map(|job| job.into_new_job(None))
        .collect::<ApiResult<Vec<_>>>()?;
    let outcomes = state.store.enqueue_batch(jobs).await?;
    let jobs = outcomes
        .iter()
        .map(|outcome| BatchItem {
            id: outcome.job().id,
            duplicate: outcome.is_duplicate(),
        })
        .collect();
    Ok(Json(BatchReply { jobs }))
}

pub async fn get_job<S: JobStore>(
    State(state): State<AppState<S>>,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<Json<JobView>> {
    let Path(id) = id?;
    Ok(Json(state.store.get(id).await?.into()))
}

pub async fn list_attempts<S: JobStore>(
    State(state): State<AppState<S>>,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<Json<AttemptList>> {
    let Path(id) = id?;
    let attempts = state.store.attempts(id).await?;
    Ok(Json(AttemptList { attempts }))
}

pub async fn list_jobs<S: JobStore>(
    State(state): State<AppState<S>>,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> ApiResult<Json<JobPage>> {
    let Query(query) = query?;
    query.validate()?;
    let filter = ListFilter {
        queue: query.queue,
        state: query.state,
        group_key: query.group_key,
        before: query.before.as_deref().map(str::parse).transpose()?,
        limit: query.limit.unwrap_or(DEFAULT_PAGE),
    };
    let limit = filter.effective_limit() as usize;
    let jobs = state.store.list(filter).await?;
    let next_before = if jobs.len() == limit {
        jobs.last().map(|job| Cursor::from(job).to_string())
    } else {
        None
    };
    let jobs = jobs.into_iter().map(JobView::from).collect();
    Ok(Json(JobPage { jobs, next_before }))
}

/// 200 with the cancelled job, or 202 if it is running: its worker stops it at the
/// next heartbeat.
pub async fn cancel_job<S: JobStore>(
    State(state): State<AppState<S>>,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<(StatusCode, Json<JobView>)> {
    let Path(id) = id?;
    let job = state.store.cancel(id).await?;
    let status = if job.state == JobState::Running {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(job.into())))
}

pub async fn retry_job<S: JobStore>(
    State(state): State<AppState<S>>,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<Json<JobView>> {
    let Path(id) = id?;
    Ok(Json(state.store.requeue_dead(id).await?.into()))
}

pub async fn queue_stats<S: JobStore>(
    State(state): State<AppState<S>>,
    queue: Result<Path<String>, PathRejection>,
) -> ApiResult<Json<QueueStats>> {
    let Path(queue) = queue?;
    Ok(Json(state.store.stats(&queue).await?))
}

pub async fn list_schedules<S: JobStore>(
    State(state): State<AppState<S>>,
) -> ApiResult<Json<Vec<CronSchedule>>> {
    Ok(Json(state.store.list_schedules().await?))
}

pub async fn put_schedule<S: JobStore>(
    State(state): State<AppState<S>>,
    name: Result<Path<String>, PathRejection>,
    body: Result<Json<ScheduleRequest>, JsonRejection>,
) -> ApiResult<Json<CronSchedule>> {
    let Path(name) = name?;
    let Json(request) = body?;
    request.validate()?;
    Ok(Json(
        state
            .store
            .upsert_schedule(request.into_schedule(name))
            .await?,
    ))
}

pub async fn delete_schedule<S: JobStore>(
    State(state): State<AppState<S>>,
    name: Result<Path<String>, PathRejection>,
) -> ApiResult<StatusCode> {
    let Path(name) = name?;
    state.store.delete_schedule(&name).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Liveness: the process is up. Never touches the database, so a database outage
/// does not make Kubernetes restart every pod at once.
pub async fn healthz() -> &'static str {
    "ok"
}

/// Readiness: this pod can serve traffic, which needs the database.
pub async fn readyz<S: JobStore>(State(state): State<AppState<S>>) -> ApiResult<&'static str> {
    state.store.ping().await?;
    Ok("ready")
}
