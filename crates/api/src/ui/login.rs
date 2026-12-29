//! Logging in with an admin key. The browser gets a random token in a cookie that scripts
//! cannot read, never the key; the store keeps only the token's hash.

use std::time::Duration;

use askama::Template;
use axum::Form;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Redirect, Response};
use conveyor_core::{KeyHash, Role};
use serde::Deserialize;

use super::{UiError, render};
use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::{ApiStore, AppState, new_secret};

/// The `__Host-` prefix makes browsers insist on HTTPS and on this exact host. They also
/// accept it on `http://localhost`.
const COOKIE: &str = "__Host-conveyor";
const LOGIN_FOR: Duration = Duration::from_hours(12);

#[derive(Template)]
#[template(path = "login.html")]
struct LoginPage {
    problem: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct Check {
    /// Set after a login, to find out whether the browser kept the cookie.
    #[serde(default)]
    check: bool,
}

#[derive(Deserialize)]
pub(super) struct Credentials {
    key: String,
}

fn token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .find_map(|pair| pair.trim().strip_prefix(COOKIE)?.strip_prefix('='))
}

/// The admin behind the request's cookie. `None` if there is no valid login.
pub(super) async fn caller<S: ApiStore>(
    state: &AppState<S>,
    headers: &HeaderMap,
) -> ApiResult<Option<Caller>> {
    if state.access.is_open() {
        return Ok(Some(Caller::root()));
    }
    let Some(token) = token(headers) else {
        return Ok(None);
    };
    let session = state.store.session(&KeyHash::of(token)).await?;
    Ok(session.and_then(|session| state.access.resume(session)))
}

pub(super) async fn form<S: ApiStore>(
    State(state): State<AppState<S>>,
    Query(Check { check }): Query<Check>,
    headers: HeaderMap,
) -> Result<Response, UiError> {
    if caller(&state, &headers).await?.is_some() {
        return Ok(Redirect::to("/ui").into_response());
    }
    let problem = check.then(|| {
        "Your browser did not keep the login. Open the dashboard over HTTPS, or on localhost."
            .to_owned()
    });
    Ok(Html(render(&LoginPage { problem })?).into_response())
}

pub(super) async fn submit<S: ApiStore>(
    State(state): State<AppState<S>>,
    Form(Credentials { key }): Form<Credentials>,
) -> Result<Response, UiError> {
    let store = state.store.as_ref();
    let caller = match state.access.identify(store, Some(key.trim())).await {
        Ok(caller) if caller.role == Role::Admin => caller,
        Ok(caller) => {
            let problem = format!(
                "This is a {} key. The dashboard needs an admin key.",
                caller.role
            );
            return refuse(StatusCode::FORBIDDEN, problem);
        }
        Err(error) if error.status() == StatusCode::UNAUTHORIZED => {
            return refuse(
                error.status(),
                "This key is wrong or was revoked.".to_owned(),
            );
        }
        Err(error) => return Err(error.into()),
    };
    // there is nothing to store while authentication is off
    let Some(login) = state.access.login(&caller) else {
        return Ok(Redirect::to("/ui").into_response());
    };
    let secret = new_secret().map_err(ApiError::internal)?;
    let token = KeyHash::of(secret.as_str());
    store.create_session(&token, &login, LOGIN_FOR).await?;
    tracing::info!(key_id = ?caller.key_id, "dashboard login");
    let cookie = set_cookie(secret.as_str(), LOGIN_FOR);
    Ok((cookie, Redirect::to("/ui/login?check=true")).into_response())
}

fn refuse(status: StatusCode, problem: String) -> Result<Response, UiError> {
    let page = LoginPage {
        problem: Some(problem),
    };
    Ok((status, Html(render(&page)?)).into_response())
}

fn set_cookie(value: &str, max_age: Duration) -> [(header::HeaderName, String); 1] {
    let secs = max_age.as_secs();
    let cookie =
        format!("{COOKIE}={value}; Path=/; Max-Age={secs}; Secure; HttpOnly; SameSite=Strict");
    [(header::SET_COOKIE, cookie)]
}

pub(super) async fn logout<S: ApiStore>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
) -> Result<Response, UiError> {
    if let Some(token) = token(&headers) {
        state.store.delete_session(&KeyHash::of(token)).await?;
    }
    Ok((set_cookie("", Duration::ZERO), Redirect::to("/ui/login")).into_response())
}
