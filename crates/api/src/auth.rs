//! Who is calling, and what they may do.
//!
//! A request carries `Authorization: Bearer <secret>`. The secret is either the root
//! token from the server's settings, which may do everything, or an API key from the
//! store. Routes declare the role they need with [`needs`]; anything that names a queue
//! also checks [`Caller::check_queue`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::extract::{FromRequestParts, RawPathParams, Request, State};
use axum::http::header;
use axum::http::request::Parts;
use axum::middleware::Next;
use axum::response::Response;
use conveyor_core::{ApiKey, KeyHash, KeySecret, KeyStore, Login, Role, Session};
use uuid::Uuid;

use crate::bucket::Bucket;
use crate::error::{ApiError, ApiResult};
use crate::{ApiStore, AppState};

/// How long a key is trusted before the store is asked again: the longest a revoked
/// key keeps working for requests.
const RECHECK_AFTER: Duration = Duration::from_secs(5);

/// How the API decides who may call it.
#[derive(Debug, Clone)]
pub enum AuthMode {
    /// No authentication: every caller is an admin. For local development only.
    Open,
    /// An API key, or the root token if there is one.
    Keys { root_token: Option<String> },
}

/// The authenticated caller of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    /// `None` for the root token and in [`AuthMode::Open`].
    pub key_id: Option<Uuid>,
    pub role: Role,
    /// Empty means every queue.
    queues: Vec<String>,
}

impl Caller {
    pub(crate) fn root() -> Self {
        Self {
            key_id: None,
            role: Role::Admin,
            queues: Vec::new(),
        }
    }

    /// Whether the caller is not limited to some queues.
    pub fn sees_all_queues(&self) -> bool {
        self.queues.is_empty()
    }

    pub fn may_use(&self, queue: &str) -> bool {
        self.sees_all_queues() || self.queues.iter().any(|q| q == queue)
    }

    pub fn check_queue(&self, queue: &str) -> ApiResult<()> {
        if self.may_use(queue) {
            Ok(())
        } else {
            Err(ApiError::forbidden(format!(
                "this key may not use queue `{queue}`"
            )))
        }
    }

    /// For routes whose answer covers every queue.
    pub fn check_all_queues(&self) -> ApiResult<()> {
        if self.sees_all_queues() {
            Ok(())
        } else {
            Err(ApiError::forbidden(
                "this key is limited to some queues; this needs a key for all of them",
            ))
        }
    }

    pub(crate) fn check_role(&self, needed: Role) -> ApiResult<()> {
        if self.role == needed || self.role == Role::Admin {
            Ok(())
        } else {
            Err(ApiError::forbidden(format!(
                "this needs a key with the {needed} role; yours is a {} key",
                self.role
            )))
        }
    }
}

impl From<ApiKey> for Caller {
    fn from(key: ApiKey) -> Self {
        Self {
            key_id: Some(key.id),
            role: key.role,
            queues: key.queues,
        }
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = ApiError;

    fn from_request_parts(parts: &mut Parts, _: &S) -> impl Future<Output = ApiResult<Self>> {
        let caller = parts.extensions.get::<Caller>().cloned();
        std::future::ready(caller.ok_or_else(ApiError::unauthorized))
    }
}

/// A key seen recently on this replica.
struct Known {
    caller: Caller,
    checked: Instant,
    bucket: Bucket,
}

/// Authentication state of one API replica.
#[derive(Clone)]
pub struct Access {
    mode: Arc<AuthMode>,
    /// Requests per second for keys without a rate of their own.
    default_rate: u32,
    /// Only keys the store accepted, so it cannot grow past the number of keys.
    known: Arc<Mutex<HashMap<KeyHash, Known>>>,
}

impl Access {
    pub fn new(mode: AuthMode, default_rate: u32) -> Self {
        Self {
            mode: Arc::new(mode),
            default_rate,
            known: Arc::default(),
        }
    }

    /// Finds out who sent `secret` and counts the request against their rate.
    pub(crate) async fn identify<S: KeyStore>(
        &self,
        store: &S,
        secret: Option<&str>,
    ) -> ApiResult<Caller> {
        let root_token = match self.mode.as_ref() {
            AuthMode::Open => return Ok(Caller::root()),
            AuthMode::Keys { root_token } => root_token.as_deref(),
        };
        let secret = secret.ok_or_else(ApiError::unauthorized)?;
        if root_token.is_some_and(|root| constant_time_eq(secret.as_bytes(), root.as_bytes())) {
            return Ok(Caller::root());
        }
        let hash = KeySecret::parse(secret)
            .ok_or_else(ApiError::unauthorized)?
            .hash();
        if let Some(caller) = self.recall(&hash)? {
            return Ok(caller);
        }
        let key = store.authenticate(&hash).await?;
        self.remember(hash, key)
    }

    /// Whether no login is needed.
    pub(crate) fn is_open(&self) -> bool {
        matches!(*self.mode, AuthMode::Open)
    }

    /// What a dashboard login by `caller` is stored as.
    pub(crate) fn login(&self, caller: &Caller) -> Option<Login> {
        match (caller.key_id, self.root_hash()) {
            (Some(id), _) => Some(Login::Key(id)),
            (None, Some(hash)) => Some(Login::Root(hash)),
            (None, None) => None,
        }
    }

    /// The caller behind a stored login. A login with a root token that has since been
    /// changed or removed is worth nothing.
    pub(crate) fn resume(&self, session: Session) -> Option<Caller> {
        match session {
            Session::Key(key) => Some(Caller::from(key)),
            Session::Root(hash) => (self.root_hash()? == hash).then(Caller::root),
        }
    }

    fn root_hash(&self) -> Option<KeyHash> {
        match self.mode.as_ref() {
            AuthMode::Keys { root_token } => root_token.as_deref().map(KeyHash::of),
            AuthMode::Open => None,
        }
    }

    /// The caller behind a key checked recently, or `None` if the store must be asked.
    fn recall(&self, hash: &KeyHash) -> ApiResult<Option<Caller>> {
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        match known.get_mut(hash) {
            Some(entry) if entry.checked.elapsed() < RECHECK_AFTER => {
                entry.bucket.take().map_err(ApiError::too_many_requests)?;
                Ok(Some(entry.caller.clone()))
            }
            _ => Ok(None),
        }
    }

    fn remember(&self, hash: KeyHash, key: Option<ApiKey>) -> ApiResult<Caller> {
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(key) = key else {
            known.remove(&hash);
            return Err(ApiError::unauthorized());
        };
        let rate = key
            .rate_per_sec
            .map_or(self.default_rate, i32::unsigned_abs);
        let entry = known.entry(hash).or_insert_with(|| Known {
            caller: Caller::from(key),
            checked: Instant::now(),
            bucket: Bucket::new(rate),
        });
        entry.checked = Instant::now();
        entry.bucket.take().map_err(ApiError::too_many_requests)?;
        Ok(entry.caller.clone())
    }
}

/// Authenticates every request and passes the [`Caller`] on to the handler.
pub(crate) async fn authenticate<S: ApiStore>(
    State(state): State<AppState<S>>,
    mut request: Request,
    next: Next,
) -> ApiResult<Response> {
    let secret = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let caller = state.access.identify(state.store.as_ref(), secret).await?;
    request.extensions_mut().insert(caller);
    Ok(next.run(request).await)
}

/// Lets only callers with `role`, or admins, reach a route.
pub(crate) async fn needs(
    State(role): State<Role>,
    caller: Caller,
    request: Request,
    next: Next,
) -> ApiResult<Response> {
    caller.check_role(role)?;
    Ok(next.run(request).await)
}

/// Guards every route under `/queues/{queue}`. A route there without a `queue` in its
/// path is refused.
pub(crate) async fn queue_in_path(
    caller: Caller,
    params: RawPathParams,
    request: Request,
    next: Next,
) -> ApiResult<Response> {
    let queue = params
        .iter()
        .find_map(|(name, value)| (name == "queue").then_some(value))
        .ok_or_else(|| ApiError::forbidden("no queue in the path"))?;
    caller.check_queue(queue)?;
    Ok(next.run(request).await)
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
    use super::*;

    #[test]
    fn constant_time_eq_matches_only_equal_inputs() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secret2"));
        assert!(!constant_time_eq(b"", b"x"));
    }

    #[test]
    fn a_caller_is_held_to_its_role_and_queues() {
        let caller = Caller {
            key_id: None,
            role: Role::Producer,
            queues: vec!["a".into()],
        };
        assert!(caller.check_role(Role::Producer).is_ok());
        assert!(caller.check_role(Role::Worker).is_err());
        assert!(caller.check_role(Role::Admin).is_err());
        assert!(caller.check_queue("a").is_ok());
        assert!(caller.check_queue("b").is_err());
        assert!(caller.check_all_queues().is_err());
        assert!(Caller::root().check_role(Role::Worker).is_ok());
        assert!(Caller::root().check_queue("anything").is_ok());
    }
}
