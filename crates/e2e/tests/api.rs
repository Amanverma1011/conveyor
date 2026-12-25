//! The HTTP API against a real Postgres, driven in-process through the router.

use std::collections::HashSet;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use conveyor_api::{AppState, JobPage};
use conveyor_core::{JobStore, NewJob};
use conveyor_postgres::PgJobStore;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use conveyor_e2e::{LEASE, queue, store};

const TOKEN: &str = "test-token";

async fn app() -> (Router, Arc<PgJobStore>) {
    let store = Arc::new(store().await);
    let state = AppState {
        store: Arc::clone(&store),
        api_token: Some(TOKEN.into()),
        render_metrics: None,
        sockets: conveyor_api::ws::WorkerSockets::new(
            conveyor_api::ws::WorkerSocketConfig::default(),
            conveyor_runtime::CancellationToken::new(),
        ),
    };
    (conveyor_api::router(state), store)
}

struct Reply {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    body: Value,
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    extra: &[(&str, &str)],
) -> Reply {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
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

#[tokio::test]
async fn enqueue_is_idempotent_over_http() {
    let (app, _) = app().await;
    let q = queue();
    let body = json!({ "queue": q, "kind": "email.send", "payload": { "to": "a@b.c" } });

    let first = call(
        &app,
        "POST",
        "/v1/jobs",
        Some(body.clone()),
        &[("idempotency-key", "signup-7")],
    )
    .await;
    assert_eq!(first.status, StatusCode::CREATED);
    let id = first.body["id"].as_str().unwrap().to_owned();
    assert_eq!(first.headers[header::LOCATION], format!("/v1/jobs/{id}"));

    let retry = call(
        &app,
        "POST",
        "/v1/jobs",
        Some(body),
        &[("idempotency-key", "signup-7")],
    )
    .await;
    assert_eq!(retry.status, StatusCode::OK);
    assert_eq!(retry.headers["idempotent-replayed"], "true");
    assert_eq!(retry.body["id"], id.as_str());
}

#[tokio::test]
async fn requests_without_the_token_are_rejected() {
    let (app, _) = app().await;
    let request = Request::builder()
        .uri("/v1/schedules")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let wrong = Request::builder()
        .uri("/v1/schedules")
        .header(header::AUTHORIZATION, "Bearer nope")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(wrong).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    // probes stay open so Kubernetes does not need the token.
    let health = Request::builder()
        .uri("/healthz")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(health).await.unwrap().status(),
        StatusCode::OK
    );
    let ready = Request::builder()
        .uri("/readyz")
        .body(Body::empty())
        .unwrap();
    assert_eq!(app.oneshot(ready).await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn bad_input_gets_a_structured_400() {
    let (app, _) = app().await;
    let q = queue();
    let cases = [
        json!({ "queue": q, "kind": "k", "surprise": true }),
        json!({ "queue": "Not Valid", "kind": "k" }),
        json!({ "queue": q, "kind": "k", "priority": 1000 }),
        json!({ "queue": q, "kind": "k", "delay_secs": 5, "run_at": "2030-01-01T00:00:00Z" }),
    ];
    for body in cases {
        let reply = call(&app, "POST", "/v1/jobs", Some(body.clone()), &[]).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(reply.body["error"]["code"], "invalid_request", "{body}");
    }
}

#[tokio::test]
async fn the_lease_token_is_never_exposed() {
    let (app, store) = app().await;
    let q = queue();
    let id = store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap()
        .into_job()
        .id;
    store.claim(&q, "w", 1, LEASE).await.unwrap();

    let reply = call(&app, "GET", &format!("/v1/jobs/{id}"), None, &[]).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body["state"], "running");
    assert!(reply.body.get("lease_token").is_none());

    let cancel = call(&app, "POST", &format!("/v1/jobs/{id}/cancel"), None, &[]).await;
    assert_eq!(cancel.status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn listing_pages_through_every_job_once() {
    let (app, store) = app().await;
    let q = queue();
    for _ in 0..5 {
        store
            .enqueue(NewJob::new(&q, "k", json!({})))
            .await
            .unwrap();
    }

    let mut seen = HashSet::new();
    let mut uri = format!("/v1/jobs?queue={q}&limit=2");
    loop {
        let reply = call(&app, "GET", &uri, None, &[]).await;
        assert_eq!(reply.status, StatusCode::OK);
        let page: JobPage = serde_json::from_value(reply.body).unwrap();
        seen.extend(page.jobs.iter().map(|j| j.id));
        match page.next_before {
            Some(cursor) => uri = format!("/v1/jobs?queue={q}&limit=2&before={cursor}"),
            None => break,
        }
    }
    assert_eq!(seen.len(), 5);
}

#[tokio::test]
async fn schedules_and_stats_round_trip() {
    let (app, store) = app().await;
    let q = queue();
    let name = format!("cleanup-{}", uuid::Uuid::new_v4().simple());
    let put = call(
        &app,
        "PUT",
        &format!("/v1/schedules/{name}"),
        Some(json!({ "queue": q, "kind": "cleanup", "cron": "*/5 * * * *" })),
        &[],
    )
    .await;
    assert_eq!(put.status, StatusCode::OK);
    assert_eq!(put.body["cron"], "*/5 * * * *");

    store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap();
    let stats = call(&app, "GET", &format!("/v1/queues/{q}/stats"), None, &[]).await;
    assert_eq!(stats.body["ready"], 1);

    let delete = call(&app, "DELETE", &format!("/v1/schedules/{name}"), None, &[]).await;
    assert_eq!(delete.status, StatusCode::NO_CONTENT);
    let again = call(&app, "DELETE", &format!("/v1/schedules/{name}"), None, &[]).await;
    assert_eq!(again.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn nul_characters_are_rejected_as_bad_requests() {
    let (app, _) = app().await;
    let q = queue();
    let bodies = [
        json!({ "queue": q, "kind": "k", "payload": { "text": "a\u{0}b" } }),
        json!({ "queue": q, "kind": "k", "payload": { "a\u{0}b": 1 } }),
        json!({ "queue": q, "kind": "k", "idempotency_key": "a\u{0}b" }),
    ];
    for body in bodies {
        let reply = call(&app, "POST", "/v1/jobs", Some(body), &[]).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.body);
    }
    let schedule =
        json!({ "queue": q, "kind": "k", "cron": "* * * * *", "payload": { "x": "\u{0}" } });
    let reply = call(&app, "PUT", "/v1/schedules/nul-test", Some(schedule), &[]).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn validation_errors_name_the_field() {
    let (app, _) = app().await;
    let body = json!({ "queue": queue(), "kind": "k", "priority": 1000 });
    let reply = call(&app, "POST", "/v1/jobs", Some(body), &[]).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    let message = reply.body["error"]["message"].as_str().unwrap();
    assert!(message.contains("priority"), "{message}");
}
