//! Jobs delivered over HTTP, against a real receiver.

use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use conveyor_core::{Job, JobState, JobStore, NewJob};
use conveyor_delivery::{Deliveries, Endpoints, Reach, SIGNATURE_HEADER, TIMESTAMP_HEADER, sign};
use conveyor_e2e::{config, queue, start, store, wait_for_state};
use conveyor_postgres::PgJobStore;
use conveyor_runtime::{CancellationToken, Handlers};
use serde_json::{Value, json};
use time::OffsetDateTime;
use uuid::Uuid;

static SECRET: LazyLock<String> = LazyLock::new(|| Uuid::new_v4().to_string());

type Seen = Arc<Mutex<Vec<(HeaderMap, Bytes)>>>;

/// Answers with the status in the path; from the second request on with 200.
async fn receive(
    State(seen): State<Seen>,
    Path(status): Path<u16>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let first = {
        let mut seen = seen.lock().unwrap();
        seen.push((headers, body));
        seen.len() == 1
    };
    if !first {
        return StatusCode::OK.into_response();
    }
    let extra = [("retry-after", "2"), ("location", "/200")];
    (
        StatusCode::from_u16(status).unwrap(),
        extra,
        "from the receiver",
    )
        .into_response()
}

async fn receiver() -> (String, Seen) {
    let seen = Seen::default();
    let app = Router::new()
        .route("/{status}", post(receive))
        .with_state(Arc::clone(&seen));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    (url, seen)
}

/// Delivers one job to `url` and waits until it ends.
async fn run(store: &Arc<PgJobStore>, url: &str, reach: Reach, max_attempts: i32) -> Job {
    let q = queue();
    let endpoints = json!([{ "kind": "email.send", "url": url, "secret": *SECRET }]);
    let endpoints = Endpoints::from_json(&endpoints.to_string(), reach).unwrap();
    let handlers = Deliveries::new(endpoints)
        .unwrap()
        .register(Handlers::new());
    let shutdown = CancellationToken::new();
    let worker = start(store, handlers, config(&q, "deliverer"), &shutdown);
    let job =
        NewJob::new(&q, "email.send", json!({ "to": "a@example.com" })).max_attempts(max_attempts);
    let id = store.enqueue(job).await.unwrap().into_job().id;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let job = loop {
        let job = store.get(id).await.unwrap();
        if job.state.is_terminal() {
            break job;
        }
        assert!(tokio::time::Instant::now() < deadline, "stuck: {job:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    shutdown.cancel();
    worker.await.unwrap();
    job
}

#[tokio::test]
async fn a_delivery_is_signed_and_carries_the_job() {
    let store = Arc::new(store().await);
    let (url, seen) = receiver().await;
    let job = run(&store, &format!("{url}/200"), Reach::AnywhereInsecure, 1).await;
    assert_eq!(job.state, JobState::Succeeded);
    let (headers, body) = seen.lock().unwrap()[0].clone();
    let timestamp: i64 = headers[TIMESTAMP_HEADER].to_str().unwrap().parse().unwrap();
    let age = OffsetDateTime::now_utc().unix_timestamp() - timestamp;
    assert!((0..5).contains(&age), "signed {age} s ago");
    assert_eq!(
        headers[SIGNATURE_HEADER],
        sign(&SECRET, timestamp, &body).unwrap()
    );
    let body: Value = serde_json::from_slice(&body).unwrap();
    let expected = json!({
        "job_id": job.id, "kind": "email.send", "attempt": 1, "max_attempts": 1,
        "payload": { "to": "a@example.com" },
    });
    assert_eq!(body, expected);
}

#[tokio::test]
async fn the_answer_decides_what_happens_next() {
    let store = Arc::new(store().await);
    let cases = [
        (204, JobState::Succeeded, 1),
        (429, JobState::Succeeded, 2),
        (500, JobState::Succeeded, 2),
        (503, JobState::Succeeded, 2),
        (302, JobState::Dead, 1),
        (400, JobState::Dead, 1),
        (404, JobState::Dead, 1),
    ];
    for (status, state, attempts) in cases {
        let (url, seen) = receiver().await;
        let url = format!("{url}/{status}");
        let job = run(&store, &url, Reach::AnywhereInsecure, 3).await;
        assert_eq!((job.state, job.attempt), (state, attempts), "{status}");
        assert_eq!(
            seen.lock().unwrap().len(),
            usize::try_from(attempts).unwrap()
        );
        let history = store.attempts(job.id).await.unwrap();
        let error = history[0].error.clone().unwrap_or_default();
        if status != 204 {
            assert!(error.contains(&status.to_string()), "{error}");
        }
        if status == 400 {
            assert!(error.contains("from the receiver"), "{error}");
        }
        if let Some(second) = history.get(1) {
            // the receiver asked for two seconds; the test's own backoff is 20 ms
            let waited = second.started_at.unwrap() - history[0].finished_at.unwrap();
            assert!(waited >= Duration::from_millis(1_900), "{status}: {waited}");
        }
    }
}

#[tokio::test]
async fn a_name_that_resolves_to_a_private_address_is_never_called() {
    let store = Arc::new(store().await);
    let job = run(&store, "https://localhost/200", Reach::Public, 1).await;
    assert_eq!(job.state, JobState::Dead);
    let error = job.last_error.unwrap();
    assert!(error.contains("not on the public internet"), "{error}");
}

#[tokio::test]
async fn an_endpoint_that_does_not_answer_is_retried() {
    let store = Arc::new(store().await);
    // a port that was free a moment ago
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/200", listener.local_addr().unwrap());
    drop(listener);
    let job = run(&store, &url, Reach::AnywhereInsecure, 2).await;
    assert_eq!((job.state, job.attempt), (JobState::Dead, 2));
    let last = wait_for_state(&store, job.id, JobState::Dead, Duration::from_secs(1)).await;
    assert!(last.last_error.unwrap().starts_with("no answer"));
}
