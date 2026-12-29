//! Managing API keys. Only for admin keys that see every queue.

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use conveyor_core::{ApiKey, JobStore, KeySecret, KeyStore, NewApiKey, Role, limits};
use garde::Validate;
use rand::TryRngCore;
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::AppState;
use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};

#[derive(Debug, Deserialize, Validate)]
#[serde(deny_unknown_fields)]
pub struct KeyRequest {
    #[garde(length(bytes, min = 1, max = limits::MAX_KEY_NAME_LEN))]
    pub name: String,
    #[garde(skip)]
    pub role: Role,
    /// Empty or absent: every queue.
    #[serde(default)]
    #[garde(length(max = limits::MAX_KEY_QUEUES))]
    pub queues: Vec<String>,
    #[garde(range(min = *limits::KEY_RATE_RANGE.start(), max = *limits::KEY_RATE_RANGE.end()))]
    pub rate_per_sec: Option<i32>,
}

/// The only time the secret is shown.
#[derive(Debug, Serialize)]
pub struct CreatedKey {
    #[serde(flatten)]
    pub key: ApiKey,
    pub secret: String,
}

#[derive(Debug, Serialize)]
pub struct KeyList {
    pub keys: Vec<ApiKey>,
}

/// A new secret from the operating system's random source.
pub fn new_secret() -> Result<KeySecret, rand::rand_core::OsError> {
    let mut random = [0; 32];
    OsRng.try_fill_bytes(&mut random)?;
    Ok(KeySecret::from_random(random))
}

pub(crate) async fn create<S: JobStore + KeyStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    body: Result<Json<KeyRequest>, JsonRejection>,
) -> ApiResult<(StatusCode, Json<CreatedKey>)> {
    caller.check_all_queues()?;
    let Json(request) = body?;
    request.validate()?;
    let secret = new_secret().map_err(ApiError::internal)?;
    let new = NewApiKey {
        name: request.name,
        role: request.role,
        queues: request.queues,
        rate_per_sec: request.rate_per_sec,
    };
    let key = state.store.create_key(new, &secret.hash()).await?;
    tracing::info!(key_id = %key.id, role = %key.role, "API key created");
    let created = CreatedKey {
        key,
        secret: secret.as_str().to_owned(),
    };
    Ok((StatusCode::CREATED, Json(created)))
}

pub(crate) async fn list<S: JobStore + KeyStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
) -> ApiResult<Json<KeyList>> {
    caller.check_all_queues()?;
    let keys = state.store.list_keys().await?;
    Ok(Json(KeyList { keys }))
}

pub(crate) async fn revoke<S: JobStore + KeyStore>(
    State(state): State<AppState<S>>,
    caller: Caller,
    id: Result<Path<Uuid>, PathRejection>,
) -> ApiResult<Json<ApiKey>> {
    caller.check_all_queues()?;
    let Path(id) = id?;
    let key = state.store.revoke_key(id).await?;
    tracing::info!(key_id = %key.id, "API key revoked");
    Ok(Json(key))
}
