use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use conveyor_core::{CoreError, Cursor, Job, JobState, JobStore, ListFilter};
use conveyor_protocol::{BatchItem, BatchReply, BatchRequest, EnqueueRequest, JobPage, JobView};
use garde::Validate;
use uuid::Uuid;

use crate::AppState;
use crate::auth::Caller;
use crate::dto::{AttemptList, ListQuery, job_view, new_job};
use crate::error::{ApiError, ApiResult};

const DEFAULT_PAGE: u32 = 50;

/// The job, or 404 if it is in a queue the caller may not use: a limited key does not
/// learn which ids exist elsewhere.
pub(crate) async fn visible_job<S: JobStore>(
    store: &S,
    caller: &Caller,
    id: Uuid,
) -> ApiResult<Job> {
    let job = store.get(id).await?;
    if caller.may_use(&job.queue) {
        Ok(job)
    } else {
        Err(CoreError::NotFound.into())
    }
}

pub async fn enqueue<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    headers: HeaderMap,
    body: Result<Json<EnqueueRequest>, JsonRejection>,
) -> ApiResult<Response> {
    let Json(request) = body?;
    request.validate()?;
    caller.check_queue(&request.queue)?;
    let header_key = headers
        .get("idempotency-key")
        .map(|v| {
            v.to_str()
                .map(str::to_owned)
                .map_err(|_| ApiError::bad_request("Idempotency-Key must be ASCII"))
        })
        .transpose()?;
    let outcome = state.store.enqueue(new_job(request, header_key)?).await?;

    let replayed = outcome.is_duplicate();
    let job = job_view(outcome.into_job());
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
    caller: Caller,
    body: Result<Json<BatchRequest>, JsonRejection>,
) -> ApiResult<Json<BatchReply>> {
    let Json(request) = body?;
    request.validate()?;
    for job in &request.jobs {
        caller.check_queue(&job.queue)?;
    }
    let jobs = request
        .jobs
        .into_iter()
        .map(|job| new_job(job, None))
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
    caller: Caller,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<Json<JobView>> {
    let Path(id) = id?;
    let job = visible_job(state.store.as_ref(), &caller, id).await?;
    Ok(Json(job_view(job)))
}

pub async fn list_attempts<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<Json<AttemptList>> {
    let Path(id) = id?;
    visible_job(state.store.as_ref(), &caller, id).await?;
    let attempts = state.store.attempts(id).await?;
    Ok(Json(AttemptList { attempts }))
}

pub async fn list_jobs<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> ApiResult<Json<JobPage>> {
    let Query(query) = query?;
    query.validate()?;
    match &query.queue {
        Some(queue) => caller.check_queue(queue)?,
        None => caller.check_all_queues()?,
    }
    let filter = ListFilter {
        queue: query.queue,
        state: query.state,
        group_key: query.group_key,
        kind: query.kind,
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
    let jobs = jobs.into_iter().map(job_view).collect();
    Ok(Json(JobPage { jobs, next_before }))
}

/// 200 with the cancelled job, or 202 if it is running: its worker stops it at the
/// next heartbeat.
pub async fn cancel_job<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<(StatusCode, Json<JobView>)> {
    let Path(id) = id?;
    visible_job(state.store.as_ref(), &caller, id).await?;
    let job = state.store.cancel(id).await?;
    let status = if job.state == JobState::Running {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(job_view(job))))
}

pub async fn retry_job<S: JobStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<Json<JobView>> {
    let Path(id) = id?;
    visible_job(state.store.as_ref(), &caller, id).await?;
    Ok(Json(job_view(state.store.requeue_dead(id).await?)))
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
