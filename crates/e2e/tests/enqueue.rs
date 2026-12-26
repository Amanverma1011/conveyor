//! Idempotency conflicts, batches, and enqueueing inside the caller's transaction.

use std::time::Duration;

use conveyor_core::{CoreError, EnqueueOutcome, JobState, JobStore, ListFilter, NewJob, limits};
use conveyor_e2e::{LEASE, private_store, queue, store};
use conveyor_postgres::enqueue_in;
use serde_json::json;

fn keyed(queue: &str, key: &str, n: i32) -> NewJob {
    NewJob::new(queue, "k", json!({ "n": n })).idempotency_key(key)
}

async fn count(store: &conveyor_postgres::PgJobStore, queue: &str) -> usize {
    let filter = ListFilter {
        queue: Some(queue.to_owned()),
        limit: 500,
        ..Default::default()
    };
    store.list(filter).await.unwrap().len()
}

#[tokio::test]
async fn a_key_reused_for_a_different_request_is_a_conflict() {
    let store = store().await;
    let q = queue();
    let first = store.enqueue(keyed(&q, "a", 1)).await.unwrap().into_job();
    let repeat = store.enqueue(keyed(&q, "a", 1)).await.unwrap();
    assert!(repeat.is_duplicate());
    assert_eq!(repeat.job().id, first.id);
    for other in [
        keyed(&q, "a", 2),
        keyed(&q, "a", 1).priority(3),
        keyed(&q, "a", 1).delay(Duration::from_secs(5)),
    ] {
        let error = store.enqueue(other).await.unwrap_err();
        assert!(matches!(error, CoreError::Conflict(_)), "{error}");
    }
    assert_eq!(count(&store, &q).await, 1);
}

#[tokio::test]
async fn a_key_from_an_older_release_still_returns_its_job() {
    let store = store().await;
    let q = queue();
    let first = store.enqueue(keyed(&q, "a", 1)).await.unwrap().into_job();
    sqlx::query("update jobs set request_fingerprint = null where id = $1")
        .bind(first.id)
        .execute(store.pool())
        .await
        .unwrap();
    let repeat = store.enqueue(keyed(&q, "a", 2)).await.unwrap();
    assert!(repeat.is_duplicate());
}

#[tokio::test]
async fn enqueue_in_follows_the_callers_transaction() {
    let store = store().await;
    let q = queue();
    let mut tx = store.pool().begin().await.unwrap();
    enqueue_in(&mut tx, &keyed(&q, "a", 1)).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(count(&store, &q).await, 0);

    let mut tx = store.pool().begin().await.unwrap();
    let job = enqueue_in(&mut tx, &keyed(&q, "a", 1)).await.unwrap();
    assert!(!job.is_duplicate());
    let bad = NewJob::new("BAD QUEUE", "k", json!({}));
    assert!(enqueue_in(&mut tx, &bad).await.is_err());
    tx.commit().await.unwrap();
    assert_eq!(count(&store, &q).await, 1);
}

#[tokio::test]
async fn a_batch_reports_each_job_in_order() {
    let store = store().await;
    let q = queue();
    let old = store.enqueue(keyed(&q, "b", 2)).await.unwrap().into_job();
    let outcomes = store
        .enqueue_batch(vec![
            keyed(&q, "c", 3),
            keyed(&q, "b", 2),
            NewJob::new(&q, "k", json!({})),
            keyed(&q, "c", 3),
            NewJob::new(&q, "k", json!({})).delay(Duration::from_secs(60)),
        ])
        .await
        .unwrap();
    let duplicates: Vec<bool> = outcomes.iter().map(EnqueueOutcome::is_duplicate).collect();
    assert_eq!(duplicates, [false, true, false, true, false]);
    assert_eq!(outcomes[1].job().id, old.id);
    assert_eq!(outcomes[3].job().id, outcomes[0].job().id);
    assert_eq!(count(&store, &q).await, 4);
    assert_eq!(store.claim(&q, "w", 10, LEASE).await.unwrap().len(), 3);
}

#[tokio::test]
async fn a_bad_job_rejects_the_whole_batch_and_is_named() {
    let store = store().await;
    let q = queue();
    store.enqueue(keyed(&q, "a", 1)).await.unwrap();
    let conflict = vec![NewJob::new(&q, "k", json!({})), keyed(&q, "a", 2)];
    let error = store.enqueue_batch(conflict).await.unwrap_err();
    assert!(error.to_string().contains("jobs[1]"), "{error}");
    let invalid = vec![
        NewJob::new(&q, "k", json!({})),
        NewJob::new(&q, "", json!({})),
    ];
    let error = store.enqueue_batch(invalid).await.unwrap_err();
    assert!(error.to_string().contains("jobs[1]"), "{error}");
    let many = vec![NewJob::new(&q, "k", json!({})); limits::MAX_BATCH + 1];
    assert!(store.enqueue_batch(many).await.is_err());
    assert_eq!(count(&store, &q).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_batches_with_shared_keys_create_each_job_once() {
    let store = std::sync::Arc::new(store().await);
    let q = queue();
    let mut tasks = tokio::task::JoinSet::new();
    for round in 0..8 {
        let store = std::sync::Arc::clone(&store);
        let mut jobs: Vec<NewJob> = (0..50).map(|n| keyed(&q, &format!("k{n}"), n)).collect();
        if round % 2 == 1 {
            jobs.reverse();
        }
        tasks.spawn(async move { store.enqueue_batch(jobs).await.unwrap() });
    }
    let mut created = 0;
    while let Some(outcomes) = tasks.join_next().await {
        created += outcomes
            .unwrap()
            .iter()
            .filter(|o| !o.is_duplicate())
            .count();
    }
    assert_eq!(created, 50);
    assert_eq!(count(&store, &q).await, 50);
}

#[tokio::test]
async fn running_replicas_survive_a_migration_that_adds_a_column() {
    let store = private_store().await;
    let q = queue();
    for _ in 0..2 {
        store.enqueue(keyed(&q, "a", 1)).await.unwrap();
    }
    // the next release's migration, while this replica keeps its prepared statements
    sqlx::query("alter table jobs add column from_the_future text")
        .execute(store.pool())
        .await
        .unwrap();
    let job = store.enqueue(keyed(&q, "a", 1)).await.unwrap().into_job();
    assert_eq!(store.get(job.id).await.unwrap().state, JobState::Available);
    assert_eq!(store.claim(&q, "w", 1, LEASE).await.unwrap().len(), 1);
}
