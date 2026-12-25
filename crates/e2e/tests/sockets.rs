//! WebSocket workers end to end: a real server on a loopback port, a real
//! WebSocket client, a real Postgres.

use std::sync::Arc;
use std::time::Duration;

use conveyor_api::AppState;
use conveyor_api::ws::protocol::close;
use conveyor_api::ws::{WorkerSocketConfig, WorkerSockets};
use conveyor_core::{JobState, JobStore, NewJob};
use conveyor_e2e::{fast_retry, queue, store, wait_for_state};
use conveyor_postgres::PgJobStore;
use conveyor_runtime::CancellationToken;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uuid::Uuid;

const TOKEN: &str = "socket-token";

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Server {
    url: String,
    store: Arc<PgJobStore>,
    shutdown: CancellationToken,
}

/// Serves the API on a free port with short socket timings.
async fn server() -> Server {
    let store = Arc::new(store().await);
    let shutdown = CancellationToken::new();
    let config = WorkerSocketConfig {
        handshake_timeout: Duration::from_millis(500),
        ping_interval: Duration::from_millis(200),
        silence_timeout: Duration::from_millis(800),
        sweep_interval: Duration::from_millis(100),
        lease: Duration::from_secs(3),
        poll_interval: Duration::from_millis(50),
        drain_grace: Duration::from_secs(2),
        retry: fast_retry(),
        ..WorkerSocketConfig::default()
    };
    let state = AppState {
        store: Arc::clone(&store),
        api_token: Some(TOKEN.into()),
        render_metrics: None,
        sockets: WorkerSockets::new(config, shutdown.clone()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, conveyor_api::router(state)).await });
    Server {
        url: format!("ws://{addr}/v1/workers/connect"),
        store,
        shutdown,
    }
}

async fn connect(server: &Server) -> Socket {
    let mut request = server.url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

async fn send(socket: &mut Socket, frame: Value) {
    socket.send(Message::text(frame.to_string())).await.unwrap();
}

fn hello(worker_id: &str, q: &str, credits: u32) -> Value {
    json!({ "type": "hello", "protocol": 1, "worker_id": worker_id, "queue": q, "kinds": ["k"], "credits": credits })
}

/// Next JSON frame of type `kind`, answering pings on the way. Panics on close.
async fn next_of(socket: &mut Socket, kind: &str) -> Value {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("no frame within 5s")
            .expect("socket ended")
            .expect("socket error");
        let Message::Text(text) = frame else {
            assert!(
                !frame.is_close(),
                "closed while waiting for {kind}: {frame:?}"
            );
            continue;
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        if value["type"] == "ping" && kind != "ping" {
            send(socket, json!({ "type": "pong", "t": value["t"] })).await;
            continue;
        }
        if value["type"] == kind {
            return value;
        }
    }
}

/// Reads frames without answering pings until the server closes; returns the code.
async fn close_code(socket: &mut Socket) -> u16 {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("socket stayed open");
        match frame {
            Some(Ok(Message::Close(Some(frame)))) => return frame.code.into(),
            Some(Ok(_)) => {}
            other => panic!("socket ended without a close frame: {other:?}"),
        }
    }
}

async fn enqueue(store: &PgJobStore, q: &str) -> Uuid {
    store
        .enqueue(NewJob::new(q, "k", json!({ "n": 1 })))
        .await
        .unwrap()
        .into_job()
        .id
}

#[tokio::test]
async fn a_socket_worker_runs_a_job_to_success() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-1", &q, 4)).await;
    let welcome = next_of(&mut socket, "hello").await;
    assert_eq!(welcome["credits"], 4);

    let job = next_of(&mut socket, "job").await;
    assert_eq!(job["job_id"], id.to_string());
    assert!(
        job.get("lease_token").is_none(),
        "the lease token stays on the server"
    );
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "ok" }),
    )
    .await;
    wait_for_state(
        &server.store,
        id,
        JobState::Succeeded,
        Duration::from_secs(5),
    )
    .await;
}

#[tokio::test]
async fn a_killed_socket_workers_job_goes_to_another_worker() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut first = connect(&server).await;
    send(&mut first, hello("ts-a", &q, 1)).await;
    next_of(&mut first, "job").await;
    drop(first); // the worker process dies mid-job

    let mut second = connect(&server).await;
    send(&mut second, hello("ts-b", &q, 1)).await;
    let job = next_of(&mut second, "job").await;
    assert_eq!(job["job_id"], id.to_string());
    assert_eq!(job["attempt"], 2);
    send(
        &mut second,
        json!({ "type": "ack", "job_id": id, "attempt": 2, "outcome": "ok" }),
    )
    .await;
    wait_for_state(
        &server.store,
        id,
        JobState::Succeeded,
        Duration::from_secs(5),
    )
    .await;
}

#[tokio::test]
async fn a_stale_ack_after_reassignment_is_rejected() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-stale", &q, 1)).await;
    next_of(&mut socket, "job").await;

    // the job is taken back behind this worker's back, as if its lease had expired
    sqlx::query(
        "update jobs set state = 'available', lease_token = null, lease_expires_at = null where id = $1",
    )
    .bind(id)
    .execute(server.store.pool())
    .await
    .unwrap();
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "ok" }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let job = server.store.get(id).await.unwrap();
    assert_ne!(
        job.state,
        JobState::Succeeded,
        "a stale ack completed the job"
    );
}

#[tokio::test]
async fn the_server_enforces_handshake_heartbeat_and_identity() {
    let server = server().await;
    let q = queue();

    let mut silent = connect(&server).await;
    assert_eq!(close_code(&mut silent).await, close::HANDSHAKE_TIMEOUT);

    let mut no_pongs = connect(&server).await;
    send(&mut no_pongs, hello("ts-quiet", &q, 1)).await;
    assert_eq!(close_code(&mut no_pongs).await, close::HEARTBEAT_TIMEOUT);

    let mut twice = connect(&server).await;
    send(&mut twice, hello("ts-twice", &q, 1)).await;
    send(&mut twice, hello("ts-twice", &q, 1)).await;
    assert_eq!(close_code(&mut twice).await, close::DUPLICATE_HANDSHAKE);

    let mut old = connect(&server).await;
    send(&mut old, hello("ts-same", &q, 1)).await;
    next_of(&mut old, "hello").await;
    let mut new = connect(&server).await;
    send(&mut new, hello("ts-same", &q, 1)).await;
    assert_eq!(close_code(&mut old).await, close::REPLACED);

    let mut greedy = connect(&server).await;
    send(&mut greedy, hello("ts-greedy", &q, 100_000)).await;
    assert_eq!(close_code(&mut greedy).await, close::INVALID);
}

#[tokio::test]
async fn shutdown_drains_before_closing() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-drain", &q, 1)).await;
    next_of(&mut socket, "job").await;

    server.shutdown.cancel();
    next_of(&mut socket, "drain").await;
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "ok" }),
    )
    .await;
    assert_eq!(close_code(&mut socket).await, close::GOING_AWAY);
    wait_for_state(
        &server.store,
        id,
        JobState::Succeeded,
        Duration::from_secs(5),
    )
    .await;
}

#[tokio::test]
async fn a_permanent_failure_is_recorded_with_its_message() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-fail", &q, 1)).await;
    next_of(&mut socket, "job").await;
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "permanent", "message": "bad address" }),
    )
    .await;
    let job = wait_for_state(&server.store, id, JobState::Dead, Duration::from_secs(5)).await;
    assert_eq!(job.last_error.as_deref(), Some("bad address"));
}
