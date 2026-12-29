//! One worker connection from `hello` to close.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use conveyor_core::{JobStore, KeyStore, WorkerSession};
use futures_util::StreamExt;
use futures_util::stream::SplitStream;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::frames::{Close, write_frames};
use super::handshake::{self, Hello};
use super::inflight::{Ack, AckResult, Dropped, InFlight};
use super::{WorkerSocketConfig, WorkerSockets, presence};
use crate::auth::Caller;
use conveyor_protocol::ws::{ClientMessage, PROTOCOL_VERSION, ServerMessage, close};

/// Shortest time between a claim and one caused by a notification. A producer that
/// enqueues thousands of jobs a second would otherwise make every idle session claim
/// for each of them.
const WAKE_GAP: Duration = Duration::from_millis(25);

/// How long the writer may take to flush the close frame before it is dropped.
const CLOSE_FLUSH: Duration = Duration::from_secs(1);

pub(crate) async fn run<S: JobStore + KeyStore>(
    socket: WebSocket,
    caller: Caller,
    store: Arc<S>,
    sockets: WorkerSockets,
) {
    let (sink, mut stream) = socket.split();
    let (out, frames) = mpsc::channel(sockets.config.outbound_buffer);
    let writer = tokio::spawn(write_frames(sink, frames));
    let close = match handshake::receive(&mut stream, &sockets.config).await {
        Ok(hello) if !caller.may_use(&hello.queue) => Err(Close::new(
            close::INVALID,
            format!("this key may not use queue `{}`", hello.queue),
        )),
        Ok(hello) => Ok(serve(hello, stream, &out, caller, store, &sockets).await),
        Err(close) => Err(close),
    }
    .unwrap_or_else(|close| close);
    tracing::info!(code = ?close.code, reason = %close.reason, "worker socket closed");
    if let Some(code) = close.code {
        let frame = CloseFrame {
            code,
            reason: close.reason.into(),
        };
        // a full buffer means the worker stopped reading; it gets no close frame
        if out.try_send(Message::Close(Some(frame))).is_err() {
            writer.abort();
        }
    }
    drop(out);
    if tokio::time::timeout(CLOSE_FLUSH, writer).await.is_err() {
        tracing::warn!("worker socket did not flush its close frame in time");
    }
}

async fn serve<S: JobStore + KeyStore>(
    hello: Hello,
    stream: SplitStream<WebSocket>,
    out: &mpsc::Sender<Message>,
    caller: Caller,
    store: Arc<S>,
    sockets: &WorkerSockets,
) -> Close {
    let session_id = Uuid::now_v7();
    let replaced = sockets.registry.register(&hello.worker_id, session_id);
    tracing::info!(worker = %hello.worker_id, queue = %hello.queue, credits = hello.credits, "worker socket connected");
    let config = &sockets.config;
    let welcome = ServerMessage::Hello {
        protocol: PROTOCOL_VERSION,
        session_id,
        ping_interval_ms: millis(config.ping_interval),
        silence_timeout_ms: millis(config.silence_timeout),
        credits: hello.credits,
    };
    let mut session = Session {
        presence: presence::session(session_id, &hello),
        store,
        caller,
        config,
        hello,
        out,
        held: InFlight::default(),
        last_seen: Instant::now(),
        last_claim: Instant::now(),
        next_claim: Instant::now(),
        winding_down: None,
    };
    let close = match session.send(&welcome) {
        Ok(()) => session.run(stream, &replaced, sockets).await,
        Err(close) => close,
    };
    let Session {
        store, held, hello, ..
    } = &mut session;
    held.fail_all(
        store.as_ref(),
        &config.retry,
        &format!("worker disconnected: {}", close.reason),
    )
    .await;
    presence::forget(store.as_ref(), session_id, config.ping_interval).await;
    sockets.registry.deregister(&hello.worker_id, session_id);
    close
}

pub(super) struct Session<'a, S> {
    pub(super) store: Arc<S>,
    pub(super) caller: Caller,
    pub(super) config: &'a WorkerSocketConfig,
    pub(super) hello: Hello,
    pub(super) presence: WorkerSession,
    pub(super) out: &'a mpsc::Sender<Message>,
    pub(super) held: InFlight,
    pub(super) last_seen: Instant,
    pub(super) last_claim: Instant,
    /// When to look for work next.
    pub(super) next_claim: Instant,
    /// Set once no more jobs are claimed for this session.
    pub(super) winding_down: Option<WindingDown>,
}

/// Who ended the session. Either way the jobs in hand may finish.
#[derive(Clone, Copy)]
pub(super) enum WindingDown {
    Worker,
    Server { until: Instant },
}

impl<S: JobStore + KeyStore> Session<'_, S> {
    async fn run(
        &mut self,
        mut stream: SplitStream<WebSocket>,
        replaced: &CancellationToken,
        sockets: &WorkerSockets,
    ) -> Close {
        let shutdown = &sockets.shutdown;
        let mut ready = sockets.wake.subscribe(&self.hello.queue);
        let mut sweep = interval(self.config.sweep_interval);
        let mut renew = interval(self.config.lease / 3);
        let mut announce = interval(WorkerSession::ANNOUNCE_EVERY);
        loop {
            let result = tokio::select! {
                frame = stream.next() => self.on_frame(frame).await,
                _ = sweep.tick() => self.sweep().await,
                _ = renew.tick() => {
                    let lost = self.held.renew(self.store.as_ref(), self.config.lease, self.config.ping_interval).await;
                    self.cancel(lost)
                }
                _ = announce.tick(), if self.winding_down.is_none() => {
                    presence::announce(self.store.as_ref(), &self.presence, self.config.ping_interval).await;
                    self.check_key().await
                }
                () = tokio::time::sleep_until(self.next_claim.into()), if self.winding_down.is_none() => self.claim().await,
                Ok(()) = ready.changed(), if self.winding_down.is_none() => {
                    self.next_claim = self.next_claim.min(self.last_claim + WAKE_GAP);
                    Ok(())
                }
                () = replaced.cancelled() => Err(Close::new(close::REPLACED, "a newer connection took this worker id")),
                () = shutdown.cancelled(), if self.winding_down.is_none() => {
                    let until = Instant::now() + self.config.drain_grace;
                    self.winding_down = Some(WindingDown::Server { until });
                    self.send(&ServerMessage::Drain {})
                }
            };
            if let Err(close) = result {
                return close;
            }
            match self.winding_down {
                Some(WindingDown::Worker) if self.held.is_empty() => {
                    return Close::new(close::DRAINED, "drained");
                }
                Some(WindingDown::Server { until })
                    if self.held.is_empty() || Instant::now() >= until =>
                {
                    return Close::new(close::GOING_AWAY, "server shutting down");
                }
                _ => {}
            }
        }
    }

    async fn on_frame(&mut self, frame: Option<Result<Message, axum::Error>>) -> Result<(), Close> {
        let text = match frame {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {
                self.last_seen = Instant::now();
                return Ok(());
            }
            Some(Ok(Message::Binary(_))) => {
                return Err(Close::new(close::INVALID, "frames must be JSON text"));
            }
            Some(Ok(Message::Close(_)) | Err(_)) | None => return Err(Close::gone()),
        };
        self.last_seen = Instant::now();
        match serde_json::from_str::<ClientMessage>(&text) {
            Ok(ClientMessage::Hello { .. }) => Err(Close::new(
                close::DUPLICATE_HANDSHAKE,
                "hello was already received",
            )),
            Ok(ClientMessage::Ping { t }) => self.send(&ServerMessage::Pong { t }),
            Ok(ClientMessage::Ack {
                job_id,
                attempt,
                outcome,
                message,
                retry_after_secs,
            }) => {
                let ack = Ack {
                    job_id,
                    attempt,
                    outcome,
                    message,
                    retry_after: retry_after_secs.map(|s| Duration::from_secs(s.into())),
                };
                let result = self
                    .held
                    .ack(self.store.as_ref(), &self.config.retry, ack)
                    .await;
                match result {
                    Ok(AckResult::Recorded) => {}
                    Ok(AckResult::Stale) => {
                        tracing::warn!(%job_id, attempt, "stale ack rejected: this session no longer holds that attempt");
                    }
                    // the lease still protects the job; it is retried when it expires
                    Err(error) => {
                        tracing::error!(%job_id, %error, "could not record a socket worker's ack");
                    }
                }
                self.claim().await
            }
            Ok(ClientMessage::Drain {}) => {
                self.winding_down.get_or_insert(WindingDown::Worker);
                Ok(())
            }
            Err(error) => Err(Close::new(close::INVALID, format!("bad frame: {error}"))),
        }
    }

    async fn sweep(&mut self) -> Result<(), Close> {
        if self.last_seen.elapsed() > self.config.silence_timeout {
            return Err(Close::new(
                close::HEARTBEAT_TIMEOUT,
                "no frame within the silence timeout",
            ));
        }
        let unrenewed = self.held.drop_unrenewed(self.config.lease);
        self.cancel(unrenewed)?;
        let timed_out = self
            .held
            .expire(self.store.as_ref(), &self.config.retry)
            .await;
        self.cancel(timed_out)
    }

    /// Tells the worker to stop attempts this session no longer holds.
    fn cancel(&self, dropped: Vec<Dropped>) -> Result<(), Close> {
        for Dropped { job_id, attempt } in dropped {
            self.send(&ServerMessage::Cancel { job_id, attempt })?;
        }
        Ok(())
    }

    /// Queues a frame. A full queue means the worker is not reading.
    pub(super) fn send(&self, message: &ServerMessage) -> Result<(), Close> {
        let text = serde_json::to_string(message)
            .map_err(|e| Close::new(close::INVALID, format!("could not encode a frame: {e}")))?;
        match self.out.try_send(Message::Text(text.into())) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                Err(Close::new(close::SLOW_CONSUMER, "outbound buffer full"))
            }
            Err(TrySendError::Closed(_)) => Err(Close::gone()),
        }
    }
}

fn interval(period: Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    interval
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
