//! Enqueue and listing over HTTP: key conflicts, cursors and batches.

use axum::http::StatusCode;
use conveyor_core::{JobStore, NewJob};
use conveyor_e2e::http::{app, call};
use conveyor_e2e::{LEASE, queue};
use serde_json::json;

#[tokio::test]
async fn a_reused_key_with_a_different_body_is_a_409() {
    let (app, _) = app().await;
    let q = queue();
    let key = [("idempotency-key", "k1")];
    let body = |n: i32| Some(json!({"queue": q, "kind": "k", "payload": {"n": n}}));
    assert_eq!(
        call(&app, "POST", "/v1/jobs", body(1), &key).await.status,
        StatusCode::CREATED
    );
    assert_eq!(
        call(&app, "POST", "/v1/jobs", body(1), &key).await.status,
        StatusCode::OK
    );
    let reply = call(&app, "POST", "/v1/jobs", body(2), &key).await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.body["error"]["code"], "conflict");
}

#[tokio::test]
async fn a_cursor_outlives_its_job_and_a_bad_one_is_refused() {
    let (app, store) = app().await;
    let q = queue();
    for _ in 0..3 {
        store
            .enqueue(NewJob::new(&q, "k", json!({})))
            .await
            .unwrap();
    }
    let uri = format!("/v1/jobs?queue={q}&limit=2");
    let page = call(&app, "GET", &uri, None, &[]).await.body;
    let last = page["jobs"][1]["id"].as_str().unwrap();
    sqlx::query("delete from jobs where id = $1::uuid")
        .bind(last)
        .execute(store.pool())
        .await
        .unwrap();
    let cursor = page["next_before"].as_str().unwrap();
    let next = call(&app, "GET", &format!("{uri}&before={cursor}"), None, &[]).await;
    assert_eq!(next.body["jobs"].as_array().unwrap().len(), 1);

    let old_style = format!("{uri}&before={last}");
    let refused = call(&app, "GET", &old_style, None, &[]).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn batches_are_enqueued_over_http() {
    let (app, store) = app().await;
    let q = queue();
    let item = |key: &str| json!({"queue": q, "kind": "k", "payload": {}, "idempotency_key": key});
    let reply = call(
        &app,
        "POST",
        "/v1/jobs/batch",
        Some(json!({"jobs": [item("a"), item("b"), item("a")]})),
        &[],
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let jobs = reply.body["jobs"].as_array().unwrap();
    assert_eq!(jobs[0]["id"], jobs[2]["id"]);
    assert_eq!(jobs[2]["duplicate"], true);
    assert_eq!(store.claim(&q, "w", 10, LEASE).await.unwrap().len(), 2);

    for bad in [
        json!({"jobs": []}),
        json!({"jobs": [{"queue": "", "kind": "k"}]}),
    ] {
        let reply = call(&app, "POST", "/v1/jobs/batch", Some(bad), &[]).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    }
    // three of these fit a batch but not a single enqueue request
    let big = json!({"queue": q, "kind": "k", "payload": "x".repeat(250_000)});
    let reply = call(
        &app,
        "POST",
        "/v1/jobs/batch",
        Some(json!({"jobs": [big, big, big]})),
        &[],
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
}
