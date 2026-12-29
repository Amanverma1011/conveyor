use askama::Template;
use conveyor_core::{CoreError, KindLimit, QueueStats};

use super::monitor::QueueNow;
use super::overview::{chart, optional_rate};
use super::page::View;
use super::{format, render};
use crate::auth::Caller;
use crate::error::ApiResult;
use crate::{ApiStore, AppState};

struct Worker {
    id: String,
    transport: &'static str,
    kinds: String,
    since: String,
}

struct Limit {
    kind: String,
    rate: String,
    max_running: String,
}

impl From<&KindLimit> for Limit {
    fn from(limit: &KindLimit) -> Self {
        let rate = match (limit.rate_per_sec, limit.burst) {
            (Some(rate), Some(burst)) => format!("{rate} per second, {burst} at once"),
            (Some(rate), None) => format!("{rate} per second"),
            (None, _) => "–".to_owned(),
        };
        Self {
            kind: limit.kind.clone(),
            rate,
            max_running: limit
                .max_running
                .map_or_else(|| "–".to_owned(), |n| n.to_string()),
        }
    }
}

#[derive(Template)]
#[template(path = "queue.html")]
struct Queue<'a> {
    name: &'a str,
    ready: String,
    lag: String,
    running: String,
    scheduled: String,
    paused_jobs: String,
    dead: String,
    has_dead: bool,
    succeeded: String,
    cancelled: String,
    per_sec: String,
    failures: String,
    unclaimed: String,
    has_unclaimed: bool,
    chart: String,
    peak: String,
    paused: bool,
    paused_kinds: &'a [String],
    paused_groups: &'a [String],
    limits: Vec<Limit>,
    workers: Vec<Worker>,
}

impl<'a> Queue<'a> {
    fn new(now: &'a QueueNow, stats: &QueueStats, workers: Vec<Worker>) -> Self {
        let gauges = &now.gauges;
        let peak = now.history.iter().copied().fold(0.0, f64::max);
        Self {
            name: &gauges.queue,
            ready: format::count(gauges.ready),
            lag: gauges
                .oldest_ready_age_secs
                .map_or_else(|| "–".to_owned(), format::duration),
            running: format::count(gauges.running),
            scheduled: format::count(gauges.scheduled),
            paused_jobs: format::count(gauges.paused),
            dead: format::count(gauges.dead),
            has_dead: gauges.dead > 0,
            succeeded: format::count(stats.succeeded),
            cancelled: format::count(stats.cancelled),
            per_sec: optional_rate(now.succeeded_per_sec),
            failures: optional_rate(now.failures_per_min),
            unclaimed: format::count(now.unclaimed),
            has_unclaimed: now.unclaimed > 0,
            chart: chart(&now.history),
            peak: format::rate(peak),
            paused: now.controls.paused,
            paused_kinds: &now.controls.paused_kinds,
            paused_groups: &now.controls.paused_groups,
            limits: now.controls.limits.iter().map(Limit::from).collect(),
            workers,
        }
    }
}

#[derive(Template)]
#[template(path = "queue_head.html")]
struct Head<'a> {
    name: &'a str,
}

pub(super) async fn view<S: ApiStore>(
    state: &AppState<S>,
    caller: &Caller,
    name: &str,
) -> ApiResult<View> {
    caller.check_queue(name)?;
    let store = state.store.as_ref();
    let queues = state.monitor.queues(store).await?;
    let now = queues
        .iter()
        .find(|queue| queue.gauges.queue == name)
        .ok_or(CoreError::NotFound)?;
    let counts = store.stats(name).await?;
    let workers = store.workers(Some(name)).await?;
    let workers = workers
        .into_iter()
        .map(|worker| Worker {
            id: worker.worker_id,
            transport: if worker.transport == "websocket" {
                "WebSocket"
            } else {
                "in process"
            },
            kinds: worker.kinds.join(", "),
            since: format::time(worker.connected_at),
        })
        .collect();
    Ok(View {
        title: name.to_owned(),
        fixed: render(&Head { name })?,
        live: render(&Queue::new(now, &counts, workers))?,
    })
}
