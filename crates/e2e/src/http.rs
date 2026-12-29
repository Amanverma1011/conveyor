//! Drives the API in-process through its router, against a real Postgres.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use conveyor_api::{Access, AppState, AuthMode};
use conveyor_postgres::PgJobStore;
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

pub const TOKEN: &str = "test-token";
/// Requests per second of keys without a rate of their own.
const KEY_RATE: u32 = 1_000;

pub async fn app() -> (Router, Arc<PgJobStore>) {
    let store = Arc::new(crate::store().await);
    let state = AppState {
        store: Arc::clone(&store),
        access: Access::new(
            AuthMode::Keys {
                root_token: Some(TOKEN.into()),
            },
            KEY_RATE,
        ),
        sockets: conveyor_api::ws::WorkerSockets::new(
            conveyor_api::ws::WorkerSocketConfig::default(),
            conveyor_runtime::CancellationToken::new(),
        ),
    };
    (conveyor_api::router(state), store)
}

pub struct Reply {
    pub status: StatusCode,
    pub headers: axum::http::HeaderMap,
    pub body: Value,
}

pub async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    extra: &[(&str, &str)],
) -> Reply {
    call_as(app, TOKEN, method, uri, body, extra).await
}

/// [`call`] with another secret than the root token.
pub async fn call_as(
    app: &Router,
    secret: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
    extra: &[(&str, &str)],
) -> Reply {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {secret}"))
        .header(header::CONTENT_TYPE, "application/json");
    for (name, value) in extra {
        request = request.header(*name, *value);
    }
    let body = body.map_or_else(Body::empty, |b| Body::from(b.to_string()));
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into()));
    Reply {
        status,
        headers,
        body,
    }
}
