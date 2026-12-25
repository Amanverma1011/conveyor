//! The worker runtime end to end: real Postgres, real claim loop, real handlers.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use conveyor_core::{JobState, JobStore, NewJob};
use conveyor_postgres::PgJobStore;
use conveyor_runtime::{CancellationToken, Handlers, JobError, Worker, WorkerConfig};
use serde_json::json;
use uuid::Uuid;

use common::{fast_retry, queue, store, wait_for_state};

fn config(q: &str, id: &str) -> WorkerConfig {
    WorkerConfig {
        poll_interval: Duration::from_millis(50),
        shutdown_grace: Duration::from_secs(5),
        retry: fast_retry(),
        ..WorkerConfig::new(q, id)
    }
}

fn start(
    store: &Arc<PgJobStore>,
    handlers: Handlers,
    config: WorkerConfig,
    shutdown: &CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let worker = Worker::new(Arc::clone(store), handlers, config).expect("valid worker config");
    let _listener = conveyor_postgres::spawn_wakeup_listener(
        store.pool().clone(),
        worker.queue().to_owned(),
        worker.wake_handle(),
    );
    tokio::spawn(worker.run(shutdown.clone()))
}

#[tokio::test]
async fn many_workers_run_every_job_exactly_once() {
    let store = Arc::new(store().await);
    let q = queue();
    let runs: Arc<Mutex<HashMap<Uuid, u32>>> = Arc::default();
    let shutdown = CancellationToken::new();

    let workers: Vec<_> = (0..4)
        .map(|i| {
            let runs = Arc::clone(&runs);
            let handlers = Handlers::new().register("count", move |ctx| {
                let runs = Arc::clone(&runs);
                async move {
                    *runs.lock().unwrap().entry(ctx.job.id).or_default() += 1;
                    Ok(())
                }
            });
            start(
                &store,
                handlers,
                WorkerConfig {
                    concurrency: 16,
                    ..config(&q, &format!("w{i}"))
                },
                &shutdown,
            )
        })
        .collect();

    let total = 1_000;
    store
        .enqueue_many(
            (0..total)
                .map(|_| NewJob::new(&q, "count", json!({})))
                .collect(),
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while store.stats(&q).await.unwrap().succeeded < total {
        assert!(
            tokio::time::Instant::now() < deadline,
            "workers did not finish in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    shutdown.cancel();
    for w in workers {
        w.await.unwrap();
    }

    let runs = runs.lock().unwrap();
    assert_eq!(runs.len(), total as usize);
    assert!(runs.values().all(|&n| n == 1), "a job ran more than once");
}

#[tokio::test]
async fn retryable_errors_are_retried_until_the_budget_runs_out() {
    let store = Arc::new(store().await);
    let q = queue();
    let shutdown = CancellationToken::new();
    let handlers = Handlers::new().register("always-503", |_| async {
        Err(JobError::retryable("upstream returned 503"))
    });
    let worker = start(&store, handlers, config(&q, "w"), &shutdown);

    let id = store
        .enqueue(NewJob::new(&q, "always-503", json!({})).max_attempts(3))
        .await
        .unwrap()
        .into_job()
        .id;
    let job = wait_for_state(&store, id, JobState::Dead, Duration::from_secs(10)).await;
    assert_eq!(job.attempt, 3);
    assert_eq!(job.last_error.as_deref(), Some("upstream returned 503"));

    shutdown.cancel();
    worker.await.unwrap();
}

#[tokio::test]
async fn permanent_errors_go_straight_to_dead() {
    let store = Arc::new(store().await);
    let q = queue();
    let shutdown = CancellationToken::new();
    let handlers = Handlers::new().register("validate", |_| async {
        Err(JobError::permanent("email address is malformed"))
    });
    let worker = start(&store, handlers, config(&q, "w"), &shutdown);

    let bad = store
        .enqueue(NewJob::new(&q, "validate", json!({})))
        .await
        .unwrap()
        .into_job()
        .id;
    assert_eq!(
        wait_for_state(&store, bad, JobState::Dead, Duration::from_secs(10))
            .await
            .attempt,
        1
    );

    shutdown.cancel();
    worker.await.unwrap();
}

#[tokio::test]
async fn unknown_kinds_are_retried_until_a_worker_knows_them() {
    let store = Arc::new(store().await);
    let q = queue();
    let id = store
        .enqueue(NewJob::new(&q, "new.kind", json!({})).max_attempts(100))
        .await
        .unwrap()
        .into_job()
        .id;

    // an old worker that does not know the kind yet, as in a rolling deploy
    let old = CancellationToken::new();
    let old_worker = start(&store, Handlers::new(), config(&q, "old"), &old);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let job = store.get(id).await.unwrap();
        assert_ne!(job.state, JobState::Dead, "unknown kind must not be buried");
        if job.attempt >= 2 {
            assert!(job.last_error.unwrap().contains("no handler registered"));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "job was never retried"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    old.cancel();
    old_worker.await.unwrap();

    let new = CancellationToken::new();
    let handlers = Handlers::new().register("new.kind", |_| async { Ok(()) });
    let new_worker = start(&store, handlers, config(&q, "new"), &new);
    wait_for_state(&store, id, JobState::Succeeded, Duration::from_secs(10)).await;
    new.cancel();
    new_worker.await.unwrap();
}

#[tokio::test]
async fn a_panicking_handler_is_contained_and_retried() {
    let store = Arc::new(store().await);
    let q = queue();
    let shutdown = CancellationToken::new();
    let handlers = Handlers::new().register("panics-once", |ctx| async move {
        assert!(ctx.job.attempt > 1, "simulated bug on the first attempt");
        Ok(())
    });
    let worker = start(&store, handlers, config(&q, "w"), &shutdown);

    let id = store
        .enqueue(NewJob::new(&q, "panics-once", json!({})))
        .await
        .unwrap()
        .into_job()
        .id;
    let job = wait_for_state(&store, id, JobState::Succeeded, Duration::from_secs(10)).await;
    assert_eq!(job.attempt, 2);
    assert_eq!(job.last_error.as_deref(), Some("handler panicked"));

    shutdown.cancel();
    worker.await.unwrap();
}

#[tokio::test]
async fn slow_handlers_time_out_and_are_retried() {
    let store = Arc::new(store().await);
    let q = queue();
    let shutdown = CancellationToken::new();
    let handlers = Handlers::new().register("slow-then-fast", |ctx| async move {
        if ctx.job.attempt == 1 {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        Ok(())
    });
    let worker = start(&store, handlers, config(&q, "w"), &shutdown);

    let id = store
        .enqueue(NewJob::new(&q, "slow-then-fast", json!({})).timeout_secs(1))
        .await
        .unwrap()
        .into_job()
        .id;
    let job = wait_for_state(&store, id, JobState::Succeeded, Duration::from_secs(10)).await;
    assert_eq!(job.attempt, 2);
    assert!(job.last_error.unwrap().contains("timed out"));

    shutdown.cancel();
    worker.await.unwrap();
}

#[tokio::test]
async fn shutdown_waits_for_in_flight_jobs() {
    let store = Arc::new(store().await);
    let q = queue();
    let shutdown = CancellationToken::new();
    let started = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&started);
    let handlers = Handlers::new().register("slow", move |_| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(())
        }
    });
    let worker = start(&store, handlers, config(&q, "w"), &shutdown);

    let ids: Vec<_> = futures_ids(&store, &q, 5).await;
    while started.load(Ordering::SeqCst) < 5 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel(); // SIGTERM arrives while all five are mid-flight
    worker.await.unwrap();

    for id in ids {
        assert_eq!(
            store.get(id).await.unwrap().state,
            JobState::Succeeded,
            "in-flight job finished during drain"
        );
    }
}

#[tokio::test]
async fn handlers_are_stopped_when_the_shutdown_grace_runs_out() {
    let store = Arc::new(store().await);
    let q = queue();
    let shutdown = CancellationToken::new();
    let started = Arc::new(AtomicU32::new(0));
    let finished = Arc::new(AtomicU32::new(0));
    let (s, f) = (Arc::clone(&started), Arc::clone(&finished));
    let handlers = Handlers::new().register("slow", move |_| {
        let (s, f) = (Arc::clone(&s), Arc::clone(&f));
        async move {
            s.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(600)).await;
            f.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    let config = WorkerConfig {
        shutdown_grace: Duration::from_millis(50),
        ..config(&q, "w")
    };
    let worker = start(&store, handlers, config, &shutdown);

    futures_ids(&store, &q, 1).await;
    while started.load(Ordering::SeqCst) < 1 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    worker.await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        finished.load(Ordering::SeqCst),
        0,
        "an abandoned handler kept running after shutdown"
    );
}

#[tokio::test]
async fn a_crashed_workers_job_is_retried_within_seconds() {
    let store = Arc::new(store().await);
    let q = queue();
    let started = Arc::new(AtomicU32::new(0));
    let s = Arc::clone(&started);
    let handlers = Handlers::new().register("work", move |ctx| {
        let s = Arc::clone(&s);
        async move {
            s.fetch_add(1, Ordering::SeqCst);
            if ctx.job.attempt == 1 {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            Ok(())
        }
    });
    let short = |id: &str| WorkerConfig {
        lease: Duration::from_secs(1),
        ..config(&q, id)
    };
    // the job may run for 300 s; only the 1 s lease decides how soon it is retried
    let id = store
        .enqueue(NewJob::new(&q, "work", json!({})))
        .await
        .unwrap()
        .into_job()
        .id;
    let crashed = start(
        &store,
        handlers.clone(),
        short("crashed"),
        &CancellationToken::new(),
    );
    while started.load(Ordering::SeqCst) < 1 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    crashed.abort(); // the pod is killed: no drain, no heartbeat, no fail()
    let killed_at = std::time::Instant::now();

    let shutdown = CancellationToken::new();
    let survivor = start(&store, handlers, short("survivor"), &shutdown);
    let reaper = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            loop {
                store.reap_expired(&fast_retry(), 100).await.unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };
    let job = wait_for_state(&store, id, JobState::Succeeded, Duration::from_secs(10)).await;
    reaper.abort();
    assert_eq!(job.attempt, 2);
    assert!(
        killed_at.elapsed() < Duration::from_secs(5),
        "recovery took {:?}",
        killed_at.elapsed()
    );
    shutdown.cancel();
    survivor.await.unwrap();
}

/// Records when it is dropped, which is when the worker aborts the handler.
struct DropClock(Arc<Mutex<Option<std::time::Instant>>>);

impl Drop for DropClock {
    fn drop(&mut self) {
        *self.0.lock().unwrap() = Some(std::time::Instant::now());
    }
}

#[tokio::test]
async fn a_stuck_heartbeat_does_not_delay_the_timeout() {
    let store = Arc::new(store().await);
    let q = queue();
    let shutdown = CancellationToken::new();
    let started = Arc::new(AtomicU32::new(0));
    let dropped_at: Arc<Mutex<Option<std::time::Instant>>> = Arc::default();
    let (s, d) = (Arc::clone(&started), Arc::clone(&dropped_at));
    let handlers = Handlers::new().register("hang", move |_| {
        let clock = DropClock(Arc::clone(&d));
        s.fetch_add(1, Ordering::SeqCst);
        async move {
            let _clock = clock;
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(())
        }
    });
    let worker = start(&store, handlers, config(&q, "w"), &shutdown);
    let id = store
        .enqueue(NewJob::new(&q, "hang", json!({})).timeout_secs(1))
        .await
        .unwrap()
        .into_job()
        .id;
    while started.load(Ordering::SeqCst) < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let begun = std::time::Instant::now();

    // a row lock from another session makes every heartbeat block, like a slow
    // database
    let mut blocker = store.pool().begin().await.unwrap();
    sqlx::query("select 1 from jobs where id = $1 for update")
        .bind(id)
        .execute(&mut *blocker)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let aborted = dropped_at
        .lock()
        .unwrap()
        .expect("handler was never aborted");
    blocker.rollback().await.unwrap();

    assert!(
        aborted.duration_since(begun) < Duration::from_secs(2),
        "handler ran {:?} past a 1s timeout",
        aborted.duration_since(begun)
    );
    shutdown.cancel();
    worker.await.unwrap();
}

async fn futures_ids(store: &PgJobStore, q: &str, n: usize) -> Vec<Uuid> {
    let mut ids = Vec::new();
    for _ in 0..n {
        ids.push(
            store
                .enqueue(NewJob::new(q, "slow", json!({})))
                .await
                .unwrap()
                .into_job()
                .id,
        );
    }
    ids
}
