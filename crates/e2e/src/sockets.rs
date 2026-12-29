//! Harness for WebSocket worker tests: a real server on a loopback port and a real
//! WebSocket client.

use std::sync::Arc;
use std::time::Duration;

use conveyor_api::ws::{WorkerSocketConfig, WorkerSockets};
use conveyor_api::{Access, AppState, AuthMode};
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

/// Shorter than the ping interval the test server asks for.
const PING_EVERY: Duration = Duration::from_millis(150);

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
        // long, so that a test that needs a quick pickup shows that the wake works
        poll_interval: Duration::from_secs(2),
        drain_grace: Duration::from_secs(2),
        retry: fast_retry(),
        ..WorkerSocketConfig::default()
    };
    let sockets = WorkerSockets::new(config, shutdown.clone());
    let waker = sockets.clone();
    conveyor_postgres::spawn_listener(store.pool().clone(), move |queue| waker.wake(queue));
    let state = AppState {
        store: Arc::clone(&store),
        access: Access::new(
            AuthMode::Keys {
                root_token: Some(TOKEN.into()),
            },
            1_000,
        ),
        sockets: sockets.clone(),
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
    connect_as(server, TOKEN).await
}

pub async fn connect_as(server: &Server, secret: &str) -> Socket {
    let mut request = server.url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {secret}").parse().unwrap());
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

pub async fn send(socket: &mut Socket, frame: Value) {
    socket.send(Message::text(frame.to_string())).await.unwrap();
}

pub fn hello(worker_id: &str, q: &str, credits: u32) -> Value {
    json!({ "type": "hello", "protocol": 1, "worker_id": worker_id, "queue": q, "kinds": ["k"], "credits": credits })
}

/// Next JSON frame of type `kind`, sending pings on the way. Panics on close.
pub async fn next_of(socket: &mut Socket, kind: &str) -> Value {
    // one deadline for the whole wait: pings alone must not keep it going
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no {kind} frame within 6s"
        );
        let Ok(frame) = tokio::time::timeout(PING_EVERY, socket.next()).await else {
            send(socket, json!({ "type": "ping", "t": 1 })).await;
            continue;
        };
        let frame = frame.expect("socket ended").expect("socket error");
        let Message::Text(text) = frame else {
            assert!(
                !frame.is_close(),
                "closed while waiting for {kind}: {frame:?}"
            );
            continue;
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        if value["type"] == kind {
            return value;
        }
    }
}

/// Reads frames without sending pings until the server closes; returns the code.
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

/// Reads what has arrived; the close code if the server closed.
pub async fn closed(socket: &mut Socket) -> Option<u16> {
    while let Ok(frame) = tokio::time::timeout(Duration::from_millis(5), socket.next()).await {
        match frame {
            Some(Ok(Message::Close(Some(frame)))) => return Some(frame.code.into()),
            Some(Ok(_)) => {}
            other => panic!("socket ended without a close frame: {other:?}"),
        }
    }
    None
}

pub async fn enqueue(store: &PgJobStore, q: &str) -> Uuid {
    store
        .enqueue(NewJob::new(q, "k", json!({ "n": 1 })))
        .await
        .unwrap()
        .into_job()
        .id
}
