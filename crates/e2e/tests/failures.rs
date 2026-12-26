//! How the worker records handler failures: retries, permanent errors, unknown
//! kinds, panics and timeouts.

use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{JobState, JobStore, NewJob};
use conveyor_e2e::{config, queue, start, store, wait_for_state};
use conveyor_runtime::{CancellationToken, Handlers, JobError};
use serde_json::json;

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
async fn unknown_kinds_wait_untouched_until_a_worker_knows_them() {
    let store = Arc::new(store().await);
    let q = queue();
    let id = store
        .enqueue(NewJob::new(&q, "new.kind", json!({})).max_attempts(1))
        .await
        .unwrap()
        .into_job()
        .id;

    // an old worker that does not know the kind yet, as in a rolling deploy
    let old = CancellationToken::new();
    let handlers = Handlers::new().register("old.kind", |_| async { Ok(()) });
    let old_worker = start(&store, handlers, config(&q, "old"), &old);
    let known = store
        .enqueue(NewJob::new(&q, "old.kind", json!({})))
        .await
        .unwrap()
        .into_job()
        .id;
    wait_for_state(&store, known, JobState::Succeeded, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let waiting = store.get(id).await.unwrap();
    assert_eq!(
        (waiting.state, waiting.attempt),
        (JobState::Available, 0),
        "a worker without the handler used up an attempt"
    );
    assert_eq!(store.unclaimed(&q).await.unwrap(), 1);
    old.cancel();
    old_worker.await.unwrap();

    let new = CancellationToken::new();
    let handlers = Handlers::new().register("new.kind", |_| async { Ok(()) });
    let new_worker = start(&store, handlers, config(&q, "new"), &new);
    let done = wait_for_state(&store, id, JobState::Succeeded, Duration::from_secs(10)).await;
    assert_eq!(done.attempt, 1);
    assert_eq!(store.unclaimed(&q).await.unwrap(), 0);
    new.cancel();
    new_worker.await.unwrap();

    // a stopped worker no longer counts as able to run its kinds
    store
        .enqueue(NewJob::new(&q, "new.kind", json!({})))
        .await
        .unwrap();
    assert_eq!(store.unclaimed(&q).await.unwrap(), 1);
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
