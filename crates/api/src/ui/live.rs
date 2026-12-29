//! Keeps an open page current over a WebSocket.
//!
//! Once a second the page's live part is rendered from the database and sent if it is not
//! what the browser has. The browser says which version it has when it connects, so a
//! change between loading the page and connecting is not lost.

use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, Uri};
use axum::response::Response;
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

use super::page::{Page, version};
use super::{UiError, login};
use crate::error::ApiError;
use crate::{ApiStore, AppState};

const EVERY: Duration = Duration::from_secs(1);
/// How often the login is checked again.
const LOGIN_EVERY: Duration = Duration::from_secs(5);
/// How often the browser is asked for a sign of life, and how long it may be silent.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);
/// Longest wait for a reading or for the browser to take a frame.
const STEP: Duration = Duration::from_secs(10);

const GOING_AWAY: u16 = 1001;
/// The login ended: the page loads again and lands on the login form.
const LOGGED_OUT: u16 = 4401;

#[derive(Deserialize)]
pub(super) struct Watch {
    /// Path and query of the page.
    page: String,
    /// Version of the live part the browser shows.
    version: String,
}

#[derive(Serialize)]
struct Update<'a> {
    version: &'a str,
    html: &'a str,
}

pub(super) async fn connect<S: ApiStore>(
    State(state): State<AppState<S>>,
    Query(watch): Query<Watch>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Result<Response, UiError> {
    let uri: Uri = watch
        .page
        .parse()
        .map_err(|_| ApiError::bad_request("`page` is not a path"))?;
    let page = Page::parse(&uri)?;
    let tracker = state.sockets.tracker();
    Ok(upgrade.max_message_size(1024).on_upgrade(move |socket| {
        tracker.track_future(run(socket, state, headers, page, watch.version))
    }))
}

async fn run<S: ApiStore>(
    mut socket: WebSocket,
    state: AppState<S>,
    headers: HeaderMap,
    page: Page,
    shown: String,
) {
    let (code, reason) = watch(&mut socket, &state, &headers, &page, shown).await;
    let frame = CloseFrame {
        code,
        reason: reason.into(),
    };
    // the browser may be gone already
    let _ = timeout(STEP, socket.send(Message::Close(Some(frame)))).await;
}

/// Sends updates until the page is closed or cannot go on; returns why.
async fn watch<S: ApiStore>(
    socket: &mut WebSocket,
    state: &AppState<S>,
    headers: &HeaderMap,
    page: &Page,
    mut shown: String,
) -> (u16, &'static str) {
    let shutdown = state.sockets.shutdown();
    let mut tick = interval(EVERY);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut ping = interval(PING_EVERY);
    let mut heard = Instant::now();
    let mut caller = None;
    let mut login_checked = Instant::now();
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return (GOING_AWAY, "server shutting down"),
            frame = socket.recv() => match frame {
                Some(Ok(Message::Close(_)) | Err(_)) | None => return (GOING_AWAY, "closed"),
                Some(Ok(_)) => heard = Instant::now(),
            },
            _ = ping.tick() => {
                if heard.elapsed() > SILENCE || !send(socket, Message::Ping(Vec::new().into())).await {
                    return (GOING_AWAY, "no sign of life");
                }
            }
            _ = tick.tick() => {
                if caller.is_none() || login_checked.elapsed() >= LOGIN_EVERY {
                    match timeout(STEP, login::caller(state, headers)).await {
                        Ok(Ok(Some(current))) => caller = Some(current),
                        Ok(Ok(None)) => return (LOGGED_OUT, "logged out"),
                        // the database is away: the page says so until it is back
                        Ok(Err(_)) | Err(_) => return (GOING_AWAY, "the store is unavailable"),
                    }
                    login_checked = Instant::now();
                }
                let Some(current) = &caller else { continue };
                let html = match timeout(STEP, page.view(state, current)).await {
                    Ok(Ok(view)) => view.live,
                    Ok(Err(error)) if error.is_not_found() => {
                        return (LOGGED_OUT, "the page is gone");
                    }
                    Ok(Err(_)) | Err(_) => return (GOING_AWAY, "the store is unavailable"),
                };
                let current = version(&html);
                if current == shown {
                    continue;
                }
                let update = Update { version: &current, html: &html };
                let Ok(text) = serde_json::to_string(&update) else {
                    return (GOING_AWAY, "could not encode an update");
                };
                if !send(socket, Message::Text(text.into())).await {
                    return (GOING_AWAY, "the browser does not read");
                }
                shown = current;
            }
        }
    }
}

async fn send(socket: &mut WebSocket, message: Message) -> bool {
    matches!(timeout(STEP, socket.send(message)).await, Ok(Ok(())))
}
