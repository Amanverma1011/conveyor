//! Housekeeping that keeps the queue healthy. It runs in every API replica.
//!
//! There is no leader election: every step locks the rows it works on with
//! `SKIP LOCKED`, so replicas split the work instead of duplicating it, and losing a
//! replica never stops maintenance.

use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{JobStore, RetryPolicy, WorkerSession};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct MaintenanceConfig {
    pub interval: Duration,
    pub reap_batch: u32,
    pub cron_batch: u32,
    /// Jobs of paused or resumed groups moved at once.
    pub settle_batch: u32,
    /// Succeeded and cancelled jobs older than this are deleted.
    pub retention: Duration,
    /// Dead jobs older than this are deleted, and counted in `conveyor_purged_total`.
    /// `None` keeps them until an operator requeues them.
    pub dead_retention: Option<Duration>,
    pub purge_batch: u32,
    /// Purge runs once every this many ticks; it is the least urgent step.
    pub purge_every: u32,
    /// Ready jobs with no registered worker are counted once every this many ticks:
    /// the count reads every ready job.
    pub unclaimed_every: u32,
    pub retry: RetryPolicy,
    /// Queues whose depth is exported as Prometheus gauges.
    pub observe_queues: Vec<String>,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(1),
            reap_batch: 500,
            cron_batch: 100,
            settle_batch: 5_000,
            retention: Duration::from_hours(7 * 24),
            dead_retention: Some(Duration::from_hours(30 * 24)),
            purge_batch: 5_000,
            purge_every: 60,
            unclaimed_every: 15,
            retry: RetryPolicy::default(),
            observe_queues: Vec::new(),
        }
    }
}

pub async fn run_maintenance<S: JobStore>(
    store: Arc<S>,
    config: MaintenanceConfig,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut tick: u64 = 0;
    tracing::info!(interval = ?config.interval, "maintenance started");

    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            _ = ticker.tick() => {}
        }
        tick += 1;
        reap(store.as_ref(), &config).await;
        fire_cron(store.as_ref(), &config).await;
        settle_pauses(store.as_ref(), &config).await;
        if tick.is_multiple_of(u64::from(config.purge_every.max(1))) {
            purge(store.as_ref(), &config).await;
        }
        observe(store.as_ref(), &config).await;
        if tick.is_multiple_of(u64::from(config.unclaimed_every.max(1))) {
            observe_unclaimed(store.as_ref(), &config).await;
        }
    }
    tracing::info!("maintenance stopped");
}

/// Most reap batches in one tick, so a flood of expiries cannot keep the loop
/// from firing cron and exporting gauges; the rest waits for the next tick.
const MAX_REAP_BATCHES_PER_TICK: u32 = 10;

async fn reap<S: JobStore>(store: &S, config: &MaintenanceConfig) {
    // loop while full batches come back, so a burst of expiries (a node died with
    // 2,000 jobs on it) clears in one tick instead of four
    for _ in 0..MAX_REAP_BATCHES_PER_TICK {
        match store.reap_expired(&config.retry, config.reap_batch).await {
            Ok(0) => return,
            Ok(n) => {
                tracing::warn!(reaped = n, "took back jobs with expired leases");
                metrics::counter!("conveyor_reaped_total").increment(n);
                if n < u64::from(config.reap_batch) {
                    return;
                }
            }
            Err(error) => {
                tracing::error!(%error, "reaper failed");
                return;
            }
        }
    }
}

/// Most batches of jobs moved for paused or resumed groups in one tick.
const MAX_SETTLE_BATCHES_PER_TICK: u32 = 10;

async fn settle_pauses<S: JobStore>(store: &S, config: &MaintenanceConfig) {
    for _ in 0..MAX_SETTLE_BATCHES_PER_TICK {
        match store.settle_pauses(config.settle_batch).await {
            Ok(moved) if moved < u64::from(config.settle_batch) => return,
            Ok(_) => {}
            Err(error) => {
                tracing::error!(%error, "could not settle paused groups");
                return;
            }
        }
    }
}

async fn fire_cron<S: JobStore>(store: &S, config: &MaintenanceConfig) {
    match store.enqueue_due_cron(config.cron_batch).await {
        Ok(0) => {}
        Ok(n) => {
            tracing::info!(enqueued = n, "cron schedules fired");
            metrics::counter!("conveyor_cron_fired_total").increment(n);
        }
        Err(error) => tracing::error!(%error, "cron scheduler failed"),
    }
}

async fn purge<S: JobStore>(store: &S, config: &MaintenanceConfig) {
    // long past the point where a session counts as live
    if let Err(error) = store.purge_workers(WorkerSession::LIVE_FOR * 4).await {
        tracing::error!(%error, "worker session purge failed");
    }
    match store
        .purge_finished(config.retention, config.purge_batch)
        .await
    {
        Ok(0) => {}
        Ok(n) => {
            tracing::info!(purged = n, "purged finished jobs");
            metrics::counter!("conveyor_purged_total", "state" => "finished").increment(n);
        }
        Err(error) => tracing::error!(%error, "purge failed"),
    }
    let Some(dead_retention) = config.dead_retention else {
        return;
    };
    match store.purge_dead(dead_retention, config.purge_batch).await {
        Ok(0) => {}
        Ok(n) => {
            tracing::info!(purged = n, "purged dead jobs");
            metrics::counter!("conveyor_purged_total", "state" => "dead").increment(n);
        }
        Err(error) => tracing::error!(%error, "dead-job purge failed"),
    }
}

async fn observe<S: JobStore>(store: &S, config: &MaintenanceConfig) {
    for queue in &config.observe_queues {
        match store.gauges(queue).await {
            Ok(stats) => {
                let label = queue.clone();
                metrics::gauge!("conveyor_queue_ready", "queue" => label.clone())
                    .set(stats.ready as f64);
                metrics::gauge!("conveyor_queue_paused", "queue" => label.clone())
                    .set(stats.paused as f64);
                metrics::gauge!("conveyor_queue_scheduled", "queue" => label.clone())
                    .set(stats.scheduled as f64);
                metrics::gauge!("conveyor_queue_running", "queue" => label.clone())
                    .set(stats.running as f64);
                metrics::gauge!("conveyor_queue_dead", "queue" => label.clone())
                    .set(stats.dead as f64);
                metrics::gauge!("conveyor_queue_lag_seconds", "queue" => label)
                    .set(stats.oldest_ready_age_secs.unwrap_or(0.0));
            }
            Err(error) => tracing::warn!(%queue, %error, "could not read queue stats"),
        }
    }
}

/// Exports the ready jobs whose kind no live worker takes. A value that stays above
/// zero means a deploy forgot a handler or its workers are down.
async fn observe_unclaimed<S: JobStore>(store: &S, config: &MaintenanceConfig) {
    for queue in &config.observe_queues {
        match store.unclaimed(queue).await {
            Ok(count) => {
                metrics::gauge!("conveyor_queue_unclaimed", "queue" => queue.clone())
                    .set(count as f64);
            }
            Err(error) => tracing::warn!(%queue, %error, "could not count unclaimed jobs"),
        }
    }
}
