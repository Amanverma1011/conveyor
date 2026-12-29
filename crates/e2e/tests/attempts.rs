//! Attempt history: one entry per attempt, whatever ended it.

use std::time::Duration;

use axum::http::StatusCode;
use conveyor_core::{AttemptOutcome, CoreError, FailureOutcome, Job, JobStore, NewJob};
use conveyor_e2e::http::{app, call};
use conveyor_e2e::{LEASE, fast_retry, private_store, queue, store};
use conveyor_postgres::PgJobStore;
use serde_json::json;

async fn claim_one(store: &PgJobStore, q: &str, worker: &str) -> Job {
    // a retry waits for its backoff
    for _ in 0..100 {
        if let Some(job) = store.claim(q, worker, 1, LEASE).await.unwrap().pop() {
            return job;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing to claim in {q}");
}

#[tokio::test]
async fn every_way_an_attempt_ends_is_recorded_once() {
    // its own schema, so no other test's reaper takes the expired job first
    let store = private_store().await;
    let q = queue();
    let id = store
        .enqueue(NewJob::new(&q, "k", json!({})).max_attempts(10))
        .await
        .unwrap()
        .into_job()
        .id;
    assert_eq!(store.attempts(id).await.unwrap(), []);

    let first = claim_one(&store, &q, "w1").await.lease().unwrap();
    let retry = FailureOutcome::RetryAfter(Duration::ZERO);
    store.fail(first, "boom", retry).await.unwrap();
    // a stale write is refused and leaves no trace
    assert!(matches!(
        store.complete(first).await,
        Err(CoreError::LeaseLost)
    ));

    claim_one(&store, &q, "w2").await;
    sqlx::query("update jobs set lease_expires_at = now() - interval '1 second' where id = $1")
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap();
    assert_eq!(store.reap_expired(&fast_retry(), 10).await.unwrap(), 1);

    let third = claim_one(&store, &q, "w3").await.lease().unwrap();
    let running = store.attempts(id).await.unwrap().pop().unwrap();
    assert_eq!((running.attempt, running.outcome), (3, None));
    assert_eq!(running.worker.as_deref(), Some("w3"));
    store.complete(third).await.unwrap();

    let history = store.attempts(id).await.unwrap();
    let seen: Vec<_> = history
        .iter()
        .map(|a| (a.attempt, a.worker.as_deref(), a.outcome))
        .collect();
    assert_eq!(
        seen,
        [
            (1, Some("w1"), Some(AttemptOutcome::Failed)),
            (2, Some("w2"), Some(AttemptOutcome::Expired)),
            (3, Some("w3"), Some(AttemptOutcome::Succeeded)),
        ]
    );
    assert_eq!(history[0].error.as_deref(), Some("boom"));
    assert!(history[1].error.as_deref().unwrap().contains("lease"));
    assert_eq!(history[2].error, None);
    assert!(
        history
            .iter()
            .all(|a| a.started_at.unwrap() <= a.finished_at.unwrap())
    );
}

#[tokio::test]
async fn a_requeued_job_keeps_its_old_attempts() {
    let store = store().await;
    let q = queue();
    store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap();
    let job = claim_one(&store, &q, "w").await;
    let lease = job.lease().unwrap();
    store.fail(lease, "no", FailureOutcome::Dead).await.unwrap();
    store.requeue_dead(job.id).await.unwrap();
    let again = claim_one(&store, &q, "w").await;
    store.cancel(job.id).await.unwrap();
    store
        .finish_cancelled(again.lease().unwrap())
        .await
        .unwrap();

    let history = store.attempts(job.id).await.unwrap();
    let seen: Vec<_> = history.iter().map(|a| (a.attempt, a.outcome)).collect();
    assert_eq!(
        seen,
        [
            (1, Some(AttemptOutcome::Failed)),
            (1, Some(AttemptOutcome::Cancelled)),
        ]
    );
}

#[tokio::test]
async fn history_is_purged_with_its_job() {
    let store = private_store().await;
    store
        .enqueue(NewJob::new("q", "k", json!({})))
        .await
        .unwrap();
    let lease = claim_one(&store, "q", "w").await.lease().unwrap();
    store.complete(lease).await.unwrap();
    let count = || async {
        sqlx::query_scalar::<_, i64>("select count(*) from job_attempts")
            .fetch_one(store.pool())
            .await
            .unwrap()
    };
    assert_eq!(count().await, 1);
    assert_eq!(store.purge_finished(Duration::ZERO, 10).await.unwrap(), 1);
    assert_eq!(count().await, 0);
}

#[tokio::test]
async fn the_api_lists_attempts() {
    let (app, store) = app().await;
    let q = queue();
    store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap();
    let job = claim_one(&store, &q, "w").await;
    let uri = format!("/v1/jobs/{}/attempts", job.id);
    let reply = call(&app, "GET", &uri, None, &[]).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body["attempts"][0]["attempt"], 1);
    assert_eq!(reply.body["attempts"][0]["outcome"], json!(null));

    store.complete(job.lease().unwrap()).await.unwrap();
    let reply = call(&app, "GET", &uri, None, &[]).await;
    assert_eq!(reply.body["attempts"][0]["outcome"], "succeeded");
    assert!(!reply.body.to_string().contains("lease_token"));

    let unknown = format!("/v1/jobs/{}/attempts", uuid::Uuid::nil());
    let reply = call(&app, "GET", &unknown, None, &[]).await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
}
