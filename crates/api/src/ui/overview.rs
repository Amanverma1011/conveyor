use askama::Template;

use super::monitor::QueueNow;
use super::page::View;
use super::{format, render};
use crate::auth::Caller;
use crate::error::ApiResult;
use crate::{ApiStore, AppState};

/// One queue as text.
struct Row {
    name: String,
    ready: String,
    lag: String,
    running: String,
    scheduled: String,
    dead: String,
    has_dead: bool,
    per_sec: String,
    failures: String,
    workers: usize,
    unclaimed: String,
    has_unclaimed: bool,
    held: Option<String>,
    chart: String,
}

#[derive(Template)]
#[template(path = "overview.html")]
struct Overview {
    rows: Vec<Row>,
}

#[derive(Template)]
#[template(path = "overview_head.html")]
struct Head;

/// `None` becomes a dash: there is no rate before the second reading.
pub(super) fn optional_rate(rate: Option<f64>) -> String {
    rate.map_or_else(|| "–".to_owned(), format::rate)
}

/// Points of an SVG line in a box of 100 by 24, newest at the right.
pub(super) fn chart(history: &[f64]) -> String {
    let most = history.iter().copied().fold(0.0, f64::max);
    let steps = history.len().saturating_sub(1).max(1) as f64;
    history
        .iter()
        .enumerate()
        .map(|(i, value)| {
            let height = if most > 0.0 { value / most * 22.0 } else { 0.0 };
            format!("{:.1},{:.1}", i as f64 / steps * 100.0, 23.0 - height)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// What is paused, in a few words.
fn held(queue: &QueueNow) -> Option<String> {
    let controls = &queue.controls;
    let parts = controls.paused_kinds.len() + controls.paused_groups.len();
    if controls.paused {
        Some("paused".to_owned())
    } else if parts > 0 {
        Some(format!("{parts} paused"))
    } else {
        None
    }
}

impl From<&QueueNow> for Row {
    fn from(queue: &QueueNow) -> Self {
        let gauges = &queue.gauges;
        Self {
            name: gauges.queue.clone(),
            ready: format::count(gauges.ready),
            lag: gauges
                .oldest_ready_age_secs
                .map_or_else(|| "–".to_owned(), format::duration),
            running: format::count(gauges.running),
            scheduled: format::count(gauges.scheduled),
            dead: format::count(gauges.dead),
            has_dead: gauges.dead > 0,
            per_sec: optional_rate(queue.succeeded_per_sec),
            failures: optional_rate(queue.failures_per_min),
            workers: queue.workers,
            unclaimed: format::count(queue.unclaimed),
            has_unclaimed: queue.unclaimed > 0,
            held: held(queue),
            chart: chart(&queue.history),
        }
    }
}

pub(super) async fn view<S: ApiStore>(state: &AppState<S>, caller: &Caller) -> ApiResult<View> {
    let queues = state.monitor.queues(state.store.as_ref()).await?;
    let rows = queues
        .iter()
        .filter(|queue| caller.may_use(&queue.gauges.queue))
        .map(Row::from)
        .collect();
    Ok(View {
        title: "Queues".to_owned(),
        fixed: render(&Head)?,
        live: render(&Overview { rows })?,
    })
}

#[cfg(test)]
mod tests {
    use super::chart;

    #[test]
    fn the_chart_fits_its_box() {
        assert_eq!(chart(&[]), "");
        assert_eq!(chart(&[0.0, 0.0]), "0.0,23.0 100.0,23.0");
        assert_eq!(chart(&[1.0, 2.0, 4.0]), "0.0,17.5 50.0,12.0 100.0,1.0");
    }
}
