//! Numbers of all queues, read at most once a second however many people watch. Nothing
//! runs while nobody does.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use conveyor_core::{AttemptTotals, QueueControls, QueueGauges, Result};
use futures_util::{StreamExt, TryStreamExt, stream};
use tokio::sync::Mutex;

use crate::ApiStore;

/// Younger numbers are served again instead of read again.
const FRESH_FOR: Duration = Duration::from_millis(900);
/// Counting jobs without a worker reads every ready job, so it is done less often.
const UNCLAIMED_EVERY: Duration = Duration::from_secs(5);
/// Seconds of history behind the charts.
const HISTORY: Duration = Duration::from_secs(60);
/// Rates are averaged over this long, so that they do not jump with every second.
const RATE_OVER: Duration = Duration::from_secs(10);
/// Queues read at the same time.
const PARALLEL: usize = 4;

/// One queue as of the last reading.
#[derive(Debug, Clone)]
pub(super) struct QueueNow {
    pub gauges: QueueGauges,
    pub controls: QueueControls,
    pub workers: usize,
    /// Ready jobs whose kind no connected worker runs.
    pub unclaimed: i64,
    /// Jobs succeeded per second. `None` until there are two readings.
    pub succeeded_per_sec: Option<f64>,
    /// Attempts failed or expired per minute.
    pub failures_per_min: Option<f64>,
    /// Jobs succeeded per second over the last minute, oldest first.
    pub history: Vec<f64>,
}

#[derive(Default)]
struct Readings {
    latest: Option<(Instant, Arc<Vec<QueueNow>>)>,
    totals: VecDeque<(Instant, HashMap<String, AttemptTotals>)>,
    unclaimed: HashMap<String, (Instant, i64)>,
}

/// Shared by everyone who looks at the dashboard through this replica.
#[derive(Clone, Default)]
pub(crate) struct Monitor(Arc<Mutex<Readings>>);

impl Monitor {
    pub(super) async fn queues<S: ApiStore>(&self, store: &S) -> Result<Arc<Vec<QueueNow>>> {
        // held while reading, so that viewers who come at the same time share one reading
        let mut readings = self.0.lock().await;
        if let Some((at, queues)) = &readings.latest
            && at.elapsed() < FRESH_FOR
        {
            return Ok(Arc::clone(queues));
        }
        let queues = Arc::new(readings.read(store).await?);
        readings.latest = Some((Instant::now(), Arc::clone(&queues)));
        Ok(queues)
    }
}

impl Readings {
    async fn read<S: ApiStore>(&mut self, store: &S) -> Result<Vec<QueueNow>> {
        let names = store.queues().await?;
        self.record_totals(store.totals().await?.into_iter().collect());
        let mut workers: HashMap<String, usize> = HashMap::new();
        for worker in store.workers(None).await? {
            *workers.entry(worker.queue).or_default() += 1;
        }
        self.unclaimed.retain(|name, _| names.contains(name));
        let live: Vec<(QueueGauges, QueueControls)> = stream::iter(names)
            .map(|name| async move {
                Ok::<_, conveyor_core::CoreError>((
                    store.gauges(&name).await?,
                    store.controls(&name).await?,
                ))
            })
            .buffered(PARALLEL)
            .try_collect()
            .await?;
        let mut queues = Vec::with_capacity(live.len());
        for (gauges, controls) in live {
            let unclaimed = self.unclaimed(store, &gauges).await?;
            let history = self.history(&gauges.queue);
            let per_sec = |of: fn(&AttemptTotals) -> i64| self.rate(&gauges.queue, of);
            queues.push(QueueNow {
                workers: workers.get(&gauges.queue).copied().unwrap_or(0),
                unclaimed,
                succeeded_per_sec: per_sec(|totals| totals.succeeded),
                failures_per_min: per_sec(AttemptTotals::failures).map(|rate| rate * 60.0),
                history,
                controls,
                gauges,
            });
        }
        Ok(queues)
    }

    fn record_totals(&mut self, totals: HashMap<String, AttemptTotals>) {
        let now = Instant::now();
        // after a break the old readings say nothing about the present
        if self
            .totals
            .back()
            .is_some_and(|(at, _)| at.elapsed() > RATE_OVER)
        {
            self.totals.clear();
        }
        self.totals.push_back((now, totals));
        while self
            .totals
            .front()
            .is_some_and(|(at, _)| at.elapsed() > HISTORY)
        {
            self.totals.pop_front();
        }
    }

    async fn unclaimed<S: ApiStore>(&mut self, store: &S, gauges: &QueueGauges) -> Result<i64> {
        if gauges.ready == 0 {
            self.unclaimed.remove(&gauges.queue);
            return Ok(0);
        }
        if let Some((at, count)) = self.unclaimed.get(&gauges.queue)
            && at.elapsed() < UNCLAIMED_EVERY
        {
            return Ok(*count);
        }
        let count = store.unclaimed(&gauges.queue).await?;
        self.unclaimed
            .insert(gauges.queue.clone(), (Instant::now(), count));
        Ok(count)
    }

    /// Change per second between two readings.
    fn between(
        queue: &str,
        of: fn(&AttemptTotals) -> i64,
        (from, before): &(Instant, HashMap<String, AttemptTotals>),
        (to, after): &(Instant, HashMap<String, AttemptTotals>),
    ) -> f64 {
        let at = |totals: &HashMap<String, AttemptTotals>| totals.get(queue).map_or(0, of);
        let secs = to.duration_since(*from).as_secs_f64();
        // a queue whose totals were reset by hand must not show a negative rate
        (at(after) - at(before)).max(0) as f64 / secs.max(0.001)
    }

    fn rate(&self, queue: &str, of: fn(&AttemptTotals) -> i64) -> Option<f64> {
        let latest = self.totals.back()?;
        let earlier = self
            .totals
            .iter()
            .find(|(at, _)| latest.0.duration_since(*at) <= RATE_OVER)?;
        (earlier.0 < latest.0).then(|| Self::between(queue, of, earlier, latest))
    }

    fn history(&self, queue: &str) -> Vec<f64> {
        self.totals
            .iter()
            .zip(self.totals.iter().skip(1))
            .map(|(before, after)| Self::between(queue, |t| t.succeeded, before, after))
            .collect()
    }
}
