//! One worker connection from `hello` to close.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use conveyor_core::{ClaimRequest, JobStore, WorkerSession, oldest_slots};
use futures_util::StreamExt;
use futures_util::stream::SplitStream;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::frames::{Close, write_frames};
use super::handshake::{self, Hello};
use super::inflight::{AckResult, Dropped, InFlight};
use super::protocol::{ClientMessage, PROTOCOL_VERSION, ServerMessage, close};
use super::{WorkerSocketConfig, WorkerSockets, presence};

/// How long the writer may take to flush the close frame before it is dropped.
const CLOSE_FLUSH: Duration = Duration::from_secs(1);

pub(crate) async fn run<S: JobStore>(socket: WebSocket, store: Arc<S>, sockets: WorkerSockets) {
    let (sink, mut stream) = socket.split();
    let (out, frames) = mpsc::channel(sockets.config.outbound_buffer);
    let writer = tokio::spawn(write_frames(sink, frames));
    let close = match handshake::receive(&mut stream, &sockets.config).await {
        Ok(hello) => serve(hello, stream, &out, store, &sockets).await,
        Err(close) => close,
    };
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

async fn serve<S: JobStore>(
    hello: Hello,
    stream: SplitStream<WebSocket>,
    out: &mpsc::Sender<Message>,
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
        config,
        hello,
        out,
        held: InFlight::default(),
        started: Instant::now(),
        last_seen: Instant::now(),
    };
    let close = match session.send(&welcome) {
        Ok(()) => session.run(stream, &replaced, &sockets.shutdown).await,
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

struct Session<'a, S> {
    store: Arc<S>,
    config: &'a WorkerSocketConfig,
    hello: Hello,
    presence: WorkerSession,
    out: &'a mpsc::Sender<Message>,
    held: InFlight,
    started: Instant,
    last_seen: Instant,
}

impl<S: JobStore> Session<'_, S> {
    async fn run(
        &mut self,
        mut stream: SplitStream<WebSocket>,
        replaced: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Close {
        let mut ping = interval(self.config.ping_interval);
        let mut sweep = interval(self.config.sweep_interval);
        let mut renew = interval(self.config.lease / 3);
        let mut poll = interval(self.config.poll_interval);
        let mut announce = interval(WorkerSession::ANNOUNCE_EVERY);
        let mut drain_until: Option<Instant> = None;
        loop {
            let result = tokio::select! {
                frame = stream.next() => self.on_frame(frame).await,
                _ = ping.tick() => self.send(&ServerMessage::Ping { t: millis(self.started.elapsed()) }),
                _ = sweep.tick() => self.sweep().await,
                _ = renew.tick() => {
                    let lost = self.held.renew(self.store.as_ref(), self.config.lease, self.config.ping_interval).await;
                    self.cancel(lost)
                }
                _ = announce.tick(), if drain_until.is_none() => {
                    presence::announce(self.store.as_ref(), &self.presence, self.config.ping_interval).await;
                    Ok(())
                }
                _ = poll.tick(), if drain_until.is_none() => self.claim().await,
                () = replaced.cancelled() => Err(Close::new(close::REPLACED, "a newer connection took this worker id")),
                () = shutdown.cancelled(), if drain_until.is_none() => {
                    drain_until = Some(Instant::now() + self.config.drain_grace);
                    self.send(&ServerMessage::Drain {})
                }
            };
            if let Err(close) = result {
                return close;
            }
            if let Some(until) = drain_until
                && (self.held.is_empty() || Instant::now() >= until)
            {
                return Close::new(close::GOING_AWAY, "server shutting down");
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
            Ok(ClientMessage::Pong { t }) => {
                let rtt = millis(self.started.elapsed()).saturating_sub(t);
                tracing::trace!(worker = %self.hello.worker_id, rtt_ms = rtt, "pong");
                Ok(())
            }
            Ok(ClientMessage::Ack {
                job_id,
                attempt,
                outcome,
                message,
            }) => {
                let result = self
                    .held
                    .ack(
                        self.store.as_ref(),
                        &self.config.retry,
                        job_id,
                        attempt,
                        outcome,
                        message,
                    )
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

    /// Claims up to the free credits and sends the jobs.
    async fn claim(&mut self) -> Result<(), Close> {
        let held = u32::try_from(self.held.len()).unwrap_or(u32::MAX);
        let free = self.hello.credits.saturating_sub(held);
        if free == 0 {
            return Ok(());
        }
        let asked = Instant::now();
        let claimed = self
            .store
            .claim_with(ClaimRequest {
                queue: &self.hello.queue,
                worker_id: &self.hello.worker_id,
                kinds: Some(&self.hello.kinds),
                limit: free,
                oldest: oldest_slots(free, self.config.oldest_share, rand::random()),
                lease_for: self.config.lease,
            })
            .await;
        let jobs = match claimed {
            Ok(claimed) => claimed.jobs,
            Err(error) => {
                // the next poll tick tries again
                tracing::warn!(%error, "claim for a socket worker failed");
                return Ok(());
            }
        };
        for job in jobs {
            if !self.held.insert(&job, asked) {
                continue;
            }
            self.send(&ServerMessage::Job {
                job_id: job.id,
                attempt: job.attempt,
                max_attempts: job.max_attempts,
                kind: job.kind,
                payload: job.payload,
                timeout_secs: job.timeout_secs,
            })?;
        }
        Ok(())
    }

    /// Queues a frame. A full queue means the worker is not reading.
    fn send(&self, message: &ServerMessage) -> Result<(), Close> {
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
