//! One WebSocket connection of a worker, from `hello` to close.

use std::collections::HashMap;
use std::time::Duration;

use conveyor_protocol::ws::{AckOutcome, ClientMessage, PROTOCOL_VERSION, ServerMessage, close};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::task::{AbortHandle, Id, JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, header};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
};
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;

use crate::connection::tls;
use crate::error::WorkerError;
use crate::handler::{HandlerResult, JobContext, JobError};
use crate::worker::Worker;

/// Longest wait for a connection, for the server's `hello`, and for a frame to be sent.
const IO_TIMEOUT: Duration = Duration::from_secs(10);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// How a session ended.
pub(crate) enum End {
    /// Told to stop, and stopped.
    Drained,
    /// Reconnect.
    Lost(String),
    /// Do not reconnect.
    Fatal(WorkerError),
}

pub(crate) async fn run(worker: &Worker, url: &Url, shutdown: &CancellationToken) -> End {
    let opened = tokio::select! {
        opened = open(worker, url) => opened,
        () = shutdown.cancelled() => return End::Drained,
    };
    let (socket, timing) = match opened {
        Ok(opened) => opened,
        Err(end) => return end,
    };
    let mut session = Session {
        worker,
        socket,
        tasks: JoinSet::new(),
        running: HashMap::new(),
        last_seen: Instant::now(),
        begun: Instant::now(),
    };
    // dropping the session aborts the handlers still running: the server has already
    // given their jobs to someone else, or will
    match session.serve(&timing, shutdown).await {
        Ok(()) => End::Drained,
        Err(End::Lost(_)) if shutdown.is_cancelled() => End::Drained,
        Err(end) => end,
    }
}

/// Timings from the server's `hello`.
struct Timing {
    ping_every: Duration,
    silence: Duration,
}

/// Connects and says hello.
async fn open(worker: &Worker, url: &Url) -> Result<(Socket, Timing), End> {
    let config = &worker.config;
    let fatal = |reason: String| End::Fatal(WorkerError::Config(reason));
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|e| fatal(e.to_string()))?;
    let key = HeaderValue::from_str(&format!("Bearer {}", config.api_key))
        .map_err(|_| fatal("the API key has characters a header cannot carry".into()))?;
    request.headers_mut().insert(header::AUTHORIZATION, key);
    let connector = Connector::Rustls(tls().map_err(|e| fatal(e.to_string()))?.into());
    let connecting = connect_async_tls_with_config(request, None, true, Some(connector));
    let (mut socket, _) = match timeout(IO_TIMEOUT, connecting).await {
        Ok(Ok(connected)) => connected,
        Ok(Err(Error::Http(reply))) if matches!(reply.status().as_u16(), 401 | 403) => {
            return Err(End::Fatal(WorkerError::Refused {
                status: reply.status().as_u16(),
            }));
        }
        Ok(Err(error)) => return Err(End::Lost(error.to_string())),
        Err(_) => return Err(End::Lost("connecting timed out".into())),
    };
    let hello = ClientMessage::Hello {
        protocol: PROTOCOL_VERSION,
        worker_id: config.worker_id.clone(),
        queue: config.queue.clone(),
        kinds: worker.handlers.kinds(),
        credits: config.concurrency,
    };
    send(&mut socket, &hello).await?;
    let first = timeout(IO_TIMEOUT, next_message(&mut socket))
        .await
        .map_err(|_| End::Lost("the server did not say hello".into()))??;
    match first {
        ServerMessage::Hello {
            session_id,
            ping_interval_ms,
            silence_timeout_ms,
            ..
        } => {
            tracing::info!(%session_id, queue = %config.queue, "connected to conveyor");
            let timing = Timing {
                ping_every: Duration::from_millis(ping_interval_ms.max(1)),
                silence: Duration::from_millis(silence_timeout_ms),
            };
            Ok((socket, timing))
        }
        other => Err(End::Lost(format!("expected hello, got {other:?}"))),
    }
}

struct Session<'a> {
    worker: &'a Worker,
    socket: Socket,
    tasks: JoinSet<HandlerResult>,
    /// The attempts being run, by their task.
    running: HashMap<Id, (Uuid, i32, AbortHandle)>,
    last_seen: Instant,
    begun: Instant,
}

impl Session<'_> {
    /// Returns `Ok` when the worker was told to stop and is done.
    async fn serve(&mut self, timing: &Timing, shutdown: &CancellationToken) -> Result<(), End> {
        let mut ping = interval(timing.ping_every);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut give_up: Option<Instant> = None;
        loop {
            tokio::select! {
                message = next_message(&mut self.socket) => {
                    let message = match message {
                        // the answer to our `drain`
                        Err(End::Lost(_)) if give_up.is_some() => return Ok(()),
                        other => other?,
                    };
                    self.last_seen = Instant::now();
                    self.on_message(message);
                }
                Some(done) = self.tasks.join_next_with_id() => self.on_done(done).await?,
                _ = ping.tick() => {
                    let t = u64::try_from(self.begun.elapsed().as_millis()).unwrap_or(u64::MAX);
                    send(&mut self.socket, &ClientMessage::Ping { t }).await?;
                }
                () = sleep_until(self.last_seen + timing.silence) => {
                    return Err(End::Lost("the server went silent".into()));
                }
                () = shutdown.cancelled(), if give_up.is_none() => {
                    tracing::info!(jobs = self.running.len(), "stopping; finishing the jobs in hand");
                    give_up = Some(Instant::now() + self.worker.config.drain_grace);
                    send(&mut self.socket, &ClientMessage::Drain {}).await?;
                }
                () = sleep_until(give_up.unwrap_or(self.begun)), if give_up.is_some() => {
                    tracing::warn!(jobs = self.running.len(), "drain grace over; giving the rest back");
                    return Ok(());
                }
            }
        }
    }

    fn on_message(&mut self, message: ServerMessage) {
        match message {
            ServerMessage::Job {
                job_id,
                attempt,
                max_attempts,
                kind,
                payload,
                timeout_secs,
            } => {
                let context = JobContext {
                    job_id,
                    kind,
                    attempt,
                    max_attempts,
                    timeout: Duration::from_secs(timeout_secs.unsigned_abs().into()),
                };
                let task = self
                    .tasks
                    .spawn(self.worker.handlers.start(payload, context));
                self.running.insert(task.id(), (job_id, attempt, task));
            }
            ServerMessage::Cancel { job_id, attempt } => {
                let cancelled =
                    |(id, n, _): &&(Uuid, i32, AbortHandle)| (*id, *n) == (job_id, attempt);
                if let Some((_, _, task)) = self.running.values().find(cancelled) {
                    tracing::info!(%job_id, attempt, "job cancelled by the server");
                    task.abort();
                }
            }
            ServerMessage::Pong { t } => {
                let round_trip = self
                    .begun
                    .elapsed()
                    .saturating_sub(Duration::from_millis(t));
                tracing::trace!(?round_trip, "pong");
            }
            ServerMessage::Drain {} => {
                tracing::info!("the server is stopping; finishing the jobs in hand");
            }
            ServerMessage::Hello { .. } => tracing::warn!("the server said hello twice"),
        }
    }

    /// Reports a finished handler.
    async fn on_done(&mut self, done: Result<(Id, HandlerResult), JoinError>) -> Result<(), End> {
        let (task, result) = match done {
            Ok((task, result)) => (task, Some(result)),
            // aborted because the server cancelled the attempt: it expects no answer
            Err(error) if error.is_cancelled() => (error.id(), None),
            Err(error) => (
                error.id(),
                Some(Err(JobError::retryable("handler panicked"))),
            ),
        };
        let (Some((job_id, attempt, _)), Some(result)) = (self.running.remove(&task), result)
        else {
            return Ok(());
        };
        let (outcome, message, retry_after) = match result {
            Ok(()) => (AckOutcome::Ok, None, None),
            Err(error) => (error.outcome, Some(error.message), error.retry_after),
        };
        let ack = ClientMessage::Ack {
            job_id,
            attempt,
            outcome,
            message: message.map(shorten),
            retry_after_secs: retry_after.map(|wait| {
                let secs = wait.as_secs() + u64::from(wait.subsec_nanos() > 0);
                u32::try_from(secs).unwrap_or(u32::MAX)
            }),
        };
        send(&mut self.socket, &ack).await
    }
}

/// The server closes a connection that sends a frame over 64 KiB, and it keeps only the
/// start of an error message anyway.
fn shorten(mut message: String) -> String {
    const MAX: usize = 8 * 1024;
    if message.len() > MAX {
        message.truncate(message.floor_char_boundary(MAX));
    }
    message
}

async fn send(socket: &mut Socket, message: &ClientMessage) -> Result<(), End> {
    let text = serde_json::to_string(message)
        .map_err(|e| End::Lost(format!("could not encode a frame: {e}")))?;
    match timeout(IO_TIMEOUT, socket.send(Message::text(text))).await {
        Ok(Ok(())) => Ok(()),
        // the reason, if the server gave one, is in the close frame it sent
        Ok(Err(error)) => Err(closing_reason(socket)
            .await
            .unwrap_or(End::Lost(error.to_string()))),
        Err(_) => Err(End::Lost("sending timed out".into())),
    }
}

/// Reads what is left on a socket that no longer takes frames, up to the close frame.
async fn closing_reason(socket: &mut Socket) -> Option<End> {
    let drain = async {
        loop {
            match socket.next().await? {
                Ok(Message::Close(frame)) => return Some(closed(frame)),
                Ok(_) => {}
                Err(_) => return None,
            }
        }
    };
    timeout(Duration::from_secs(1), drain).await.ok().flatten()
}

async fn next_message(socket: &mut Socket) -> Result<ServerMessage, End> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                return serde_json::from_str(&text)
                    .map_err(|e| End::Lost(format!("bad frame from the server: {e}")));
            }
            Some(Ok(Message::Close(frame))) => return Err(closed(frame)),
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(End::Lost(error.to_string())),
            None => return Err(End::Lost("the connection ended".into())),
        }
    }
}

/// Reconnecting cannot help if another process has this worker's id, the server rejects
/// what this client sends, or the key is gone.
fn closed(frame: Option<CloseFrame>) -> End {
    let Some(frame) = frame else {
        return End::Lost("closed without a reason".into());
    };
    let code = u16::from(frame.code);
    let reason = frame.reason.to_string();
    match code {
        close::REPLACED | close::INVALID | close::KEY_REVOKED | close::DUPLICATE_HANDSHAKE => {
            End::Fatal(WorkerError::Closed { code, reason })
        }
        _ => End::Lost(format!("closed with {code}: {reason}")),
    }
}
