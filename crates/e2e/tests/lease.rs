//! Leases, fencing and job outcomes against a real Postgres: reaping, failures,
//! cancel, requeue and purge.

use std::time::Duration;

use conveyor_core::{CoreError, FailureOutcome, Job, JobState, JobStore, NewJob};
use conveyor_e2e::{LEASE, fast_retry, queue, store};
use conveyor_postgres::PgJobStore;
use serde_json::json;
use time::OffsetDateTime;
use uuid::Uuid;

/// Runs the reaper until the job reaches `state`. Tests in this file run in
/// parallel, so another test's reaper may hold the row and be the one to reap it.
async fn reap_until(store: &PgJobStore, id: Uuid, state: JobState) -> Job {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        store.reap_expired(&fast_retry(), 100).await.unwrap();
        let job = store.get(id).await.unwrap();
        if job.state == state {
            return job;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "job {id} stuck in {}",
            job.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const SHORT_LEASE: Duration = Duration::from_secs(1);

#[tokio::test]
async fn expired_lease_is_reaped_and_the_stale_worker_is_fenced() {
    let store = store().await;
    let q = queue();
    let id = store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap()
        .into_job()
        .id;

    // worker A claims with a 1 s lease, then stalls (GC pause, network partition)
    // past it. The job's 300 s timeout does not matter: the lease does.
    let a = store
        .claim(&q, "worker-a", 1, SHORT_LEASE)
        .await
        .unwrap()
        .remove(0)
        .lease()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    reap_until(&store, id, JobState::Available).await;
    tokio::time::sleep(Duration::from_millis(50)).await; // past the tiny backoff

    // worker B takes the job over with a new token.
    let b = store
        .claim(&q, "worker-b", 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(b.attempt, 2);
    let b = b.lease().unwrap();
    assert_ne!(a.token, b.token);

    // A wakes up: every write it tries is rejected.
    assert!(matches!(
        store.heartbeat(a, LEASE).await,
        Err(CoreError::LeaseLost)
    ));
    assert!(matches!(store.complete(a).await, Err(CoreError::LeaseLost)));
    assert!(matches!(
        store.fail(a, "late", FailureOutcome::Dead).await,
        Err(CoreError::LeaseLost)
    ));

    store.complete(b).await.unwrap();
    let job = store.get(id).await.unwrap();
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(job.attempt, 2);
}

#[tokio::test]
async fn reaper_buries_jobs_out_of_attempts() {
    let store = store().await;
    let q = queue();
    let id = store
        .enqueue(NewJob::new(&q, "k", json!({})).max_attempts(1))
        .await
        .unwrap()
        .into_job()
        .id;
    store.claim(&q, "w", 1, SHORT_LEASE).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let job = reap_until(&store, id, JobState::Dead).await;
    assert!(job.last_error.unwrap().contains("lease expired"));
}

#[tokio::test]
async fn failure_with_retry_reschedules_with_a_delay() {
    let store = store().await;
    let q = queue();
    store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap();
    let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
    store
        .fail(
            job.lease().unwrap(),
            "503 from upstream",
            FailureOutcome::RetryAfter(Duration::from_secs(60)),
        )
        .await
        .unwrap();

    let job = store.get(job.id).await.unwrap();
    assert_eq!(job.state, JobState::Available);
    assert!(job.run_at > OffsetDateTime::now_utc() + time::Duration::seconds(50));
    assert_eq!(job.last_error.as_deref(), Some("503 from upstream"));
    assert!(job.lease_token.is_none());
    assert!(
        store.claim(&q, "w", 1, LEASE).await.unwrap().is_empty(),
        "not claimable before its retry time"
    );
}

#[tokio::test]
async fn a_failure_message_with_nul_characters_is_still_recorded() {
    let store = store().await;
    let q = queue();
    store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap();
    let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
    store
        .fail(job.lease().unwrap(), "binary\0body", FailureOutcome::Dead)
        .await
        .unwrap();
    let job = store.get(job.id).await.unwrap();
    assert_eq!(job.state, JobState::Dead);
    assert_eq!(job.last_error.as_deref(), Some("binarybody"));
}

#[tokio::test]
async fn a_finished_job_cannot_be_cancelled() {
    let store = store().await;
    let q = queue();
    let waiting = store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap()
        .into_job();
    assert_eq!(
        store.cancel(waiting.id).await.unwrap().state,
        JobState::Cancelled
    );

    let running = store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap()
        .into_job();
    let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
    store.complete(job.lease().unwrap()).await.unwrap();
    assert!(matches!(
        store.cancel(running.id).await,
        Err(CoreError::Conflict(_))
    ));
    assert!(matches!(
        store.cancel(uuid::Uuid::new_v4()).await,
        Err(CoreError::NotFound)
    ));
}

#[tokio::test]
async fn dead_jobs_can_be_requeued_with_a_fresh_budget() {
    let store = store().await;
    let q = queue();
    store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap();
    let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
    store
        .fail(job.lease().unwrap(), "bad payload", FailureOutcome::Dead)
        .await
        .unwrap();

    let requeued = store.requeue_dead(job.id).await.unwrap();
    assert_eq!((requeued.state, requeued.attempt), (JobState::Available, 0));
    assert!(matches!(
        store.requeue_dead(job.id).await,
        Err(CoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn purge_deletes_only_old_finished_jobs_and_keeps_dead_ones() {
    let store = store().await;
    let q = queue();
    let ids = futures_finished(&store, &q).await;
    let waiting = store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap()
        .into_job();
    sqlx::query("update jobs set finished_at = now() - interval '30 days' where id = any($1)")
        .bind(&ids[..])
        .execute(store.pool())
        .await
        .unwrap();

    let week = Duration::from_hours(7 * 24);
    store.purge_finished(week, 10_000).await.unwrap();
    assert!(matches!(store.get(ids[0]).await, Err(CoreError::NotFound)));
    assert_eq!(store.get(ids[1]).await.unwrap().state, JobState::Dead);
    assert_eq!(
        store.get(waiting.id).await.unwrap().state,
        JobState::Available
    );

    store.purge_dead(week, 10_000).await.unwrap();
    assert!(matches!(store.get(ids[1]).await, Err(CoreError::NotFound)));
}

/// One succeeded and one dead job in `q`, in that order.
async fn futures_finished(store: &conveyor_postgres::PgJobStore, q: &str) -> [uuid::Uuid; 2] {
    for _ in 0..2 {
        store.enqueue(NewJob::new(q, "k", json!({}))).await.unwrap();
    }
    let mut claimed = store.claim(q, "w", 2, LEASE).await.unwrap();
    let dead = claimed.pop().unwrap();
    let done = claimed.pop().unwrap();
    store.complete(done.lease().unwrap()).await.unwrap();
    store
        .fail(dead.lease().unwrap(), "boom", FailureOutcome::Dead)
        .await
        .unwrap();
    [done.id, dead.id]
}
