//! Harness for WebSocket worker tests: a real server on a loopback port and a real
//! WebSocket client.

use std::sync::Arc;
use std::time::Duration;

use conveyor_api::AppState;
use conveyor_api::ws::{WorkerSocketConfig, WorkerSockets};
use conveyor_core::{JobStore, NewJob};
use conveyor_postgres::PgJobStore;
use conveyor_runtime::CancellationToken;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uuid::Uuid;

use crate::fast_retry;

const TOKEN: &str = "socket-token";

pub type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct Server {
    pub url: String,
    pub store: Arc<PgJobStore>,
    pub shutdown: CancellationToken,
}

/// Serves the API on a free port with short socket timings.
pub async fn server() -> Server {
    let store = Arc::new(crate::store().await);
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

pub async fn connect(server: &Server) -> Socket {
    let mut request = server.url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

pub async fn send(socket: &mut Socket, frame: Value) {
    socket.send(Message::text(frame.to_string())).await.unwrap();
}

pub fn hello(worker_id: &str, q: &str, credits: u32) -> Value {
    json!({ "type": "hello", "protocol": 1, "worker_id": worker_id, "queue": q, "kinds": ["k"], "credits": credits })
}

/// Next JSON frame of type `kind`, answering pings on the way. Panics on close.
pub async fn next_of(socket: &mut Socket, kind: &str) -> Value {
    // one deadline for the whole wait: pings alone must not keep it going
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let frame = tokio::time::timeout_at(deadline, socket.next())
            .await
            .unwrap_or_else(|_| panic!("no {kind} frame within 6s"))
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
pub async fn close_code(socket: &mut Socket) -> u16 {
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

pub async fn enqueue(store: &PgJobStore, q: &str) -> Uuid {
    store
        .enqueue(NewJob::new(q, "k", json!({ "n": 1 })))
        .await
        .unwrap()
        .into_job()
        .id
}
