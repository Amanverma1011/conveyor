//! The `PgJobStore` contract, tested against a real Postgres. These are the
//! guarantees the rest of the system relies on.

mod common;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use conveyor_core::{CoreError, FailureOutcome, JobState, JobStore, NewCronSchedule, NewJob};
use serde_json::json;

use common::{LEASE, fast_retry, make_schedule_due, queue, store};

const SHORT_LEASE: Duration = Duration::from_secs(1);

#[tokio::test]
async fn enqueue_then_claim_leases_the_job() {
    let store = store().await;
    let q = queue();
    let created = store
        .enqueue(NewJob::new(&q, "email.send", json!({"to": "a@b.c"})))
        .await
        .unwrap();
    assert!(!created.is_duplicate());

    let claimed = store.claim(&q, "w1", 10, LEASE).await.unwrap();
    assert_eq!(claimed.len(), 1);
    let job = &claimed[0];
    assert_eq!(job.state, JobState::Running);
    assert_eq!(job.attempt, 1);
    assert_eq!(job.locked_by.as_deref(), Some("w1"));
    assert!(job.lease().is_some());
    assert!(job.lease_expires_at.unwrap() > Utc::now());

    assert!(
        store.claim(&q, "w2", 10, LEASE).await.unwrap().is_empty(),
        "a running job must not be claimed again"
    );
}

#[tokio::test]
async fn concurrent_enqueues_with_one_idempotency_key_create_one_job() {
    let store = Arc::new(store().await);
    let q = queue();
    let attempts = (0..20).map(|_| {
        let store = Arc::clone(&store);
        let job =
            NewJob::new(&q, "payment.capture", json!({"amount": 100})).idempotency_key("order-42");
        tokio::spawn(async move { store.enqueue(job).await.unwrap() })
    });
    let outcomes: Vec<_> = futures_join(attempts).await;

    let created = outcomes.iter().filter(|o| !o.is_duplicate()).count();
    let ids: HashSet<_> = outcomes.iter().map(|o| o.job().id).collect();
    assert_eq!(created, 1, "exactly one request creates the job");
    assert_eq!(ids.len(), 1, "every request sees the same job");
}

#[tokio::test]
async fn concurrent_claimers_never_get_the_same_job() {
    let store = Arc::new(store().await);
    let q = queue();
    let total = 2_000;
    let jobs = (0..total)
        .map(|i| NewJob::new(&q, "k", json!({ "i": i })))
        .collect();
    assert_eq!(store.enqueue_many(jobs).await.unwrap(), total as u64);

    let claimers = (0..16).map(|w| {
        let store = Arc::clone(&store);
        let q = q.clone();
        tokio::spawn(async move {
            let mut seen = Vec::new();
            loop {
                let batch = store.claim(&q, &format!("w{w}"), 25, LEASE).await.unwrap();
                if batch.is_empty() {
                    return seen;
                }
                for job in batch {
                    store.complete(job.lease().unwrap()).await.unwrap();
                    seen.push(job.id);
                }
            }
        })
    });
    let all: Vec<_> = futures_join(claimers).await.into_iter().flatten().collect();
    let unique: HashSet<_> = all.iter().collect();
    assert_eq!(all.len(), total, "every job claimed");
    assert_eq!(unique.len(), total, "no job claimed twice");
}

#[tokio::test]
async fn claims_follow_priority_then_age() {
    let store = store().await;
    let q = queue();
    let low = store
        .enqueue(NewJob::new(&q, "k", json!({})).priority(-5))
        .await
        .unwrap()
        .into_job();
    let old = store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap()
        .into_job();
    let new = store
        .enqueue(NewJob::new(&q, "k", json!({})))
        .await
        .unwrap()
        .into_job();
    let urgent = store
        .enqueue(NewJob::new(&q, "k", json!({})).priority(10))
        .await
        .unwrap()
        .into_job();

    let order: Vec<_> = store
        .claim(&q, "w", 10, LEASE)
        .await
        .unwrap()
        .into_iter()
        .map(|j| j.id)
        .collect();
    assert_eq!(order, vec![urgent.id, old.id, new.id, low.id]);

    // One at a time must give the same order.
    let q2 = queue();
    let a = store
        .enqueue(NewJob::new(&q2, "k", json!({})))
        .await
        .unwrap()
        .into_job();
    let b = store
        .enqueue(NewJob::new(&q2, "k", json!({})).priority(1))
        .await
        .unwrap()
        .into_job();
    assert_eq!(store.claim(&q2, "w", 1, LEASE).await.unwrap()[0].id, b.id);
    assert_eq!(store.claim(&q2, "w", 1, LEASE).await.unwrap()[0].id, a.id);
}

#[tokio::test]
async fn future_jobs_wait_for_run_at() {
    let store = store().await;
    let q = queue();
    store
        .enqueue(NewJob::new(&q, "k", json!({})).run_at(Utc::now() + chrono::Duration::hours(1)))
        .await
        .unwrap();
    assert_eq!(store.claim(&q, "w", 10, LEASE).await.unwrap(), vec![]);
    let stats = store.stats(&q).await.unwrap();
    assert_eq!((stats.ready, stats.scheduled), (0, 1));
}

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

    // Worker A claims with a 1 s lease, then stalls (GC pause, network partition)
    // past it. The job's 300 s timeout does not matter: the lease does.
    let a = store
        .claim(&q, "worker-a", 1, SHORT_LEASE)
        .await
        .unwrap()
        .remove(0)
        .lease()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert!(store.reap_expired(&fast_retry(), 100).await.unwrap() >= 1);
    tokio::time::sleep(Duration::from_millis(50)).await; // past the tiny backoff

    // Worker B takes the job over with a new token.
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
    store.reap_expired(&fast_retry(), 100).await.unwrap();

    let job = store.get(id).await.unwrap();
    assert_eq!(job.state, JobState::Dead);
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
    assert!(job.run_at > Utc::now() + chrono::Duration::seconds(50));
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
async fn cancel_only_applies_to_waiting_jobs() {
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
    store.claim(&q, "w", 1, LEASE).await.unwrap();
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
async fn cron_tick_fires_exactly_once_across_concurrent_schedulers() {
    let store = Arc::new(store().await);
    let q = queue();
    let name = format!("nightly-{}", uuid::Uuid::new_v4().simple());
    store
        .upsert_schedule(NewCronSchedule {
            name: name.clone(),
            queue: q.clone(),
            kind: "report.build".into(),
            payload: json!({}),
            cron: "0 2 * * *".into(),
            enabled: true,
        })
        .await
        .unwrap();
    make_schedule_due(&store, &name).await;

    // Eight replicas run their maintenance tick at the same moment.
    let ticks = (0..8).map(|_| {
        let store = Arc::clone(&store);
        tokio::spawn(async move { store.enqueue_due_cron(100).await.unwrap() })
    });
    futures_join(ticks).await;

    let stats = store.stats(&q).await.unwrap();
    assert_eq!(stats.ready, 1, "one tick, one job");
    let schedule = store
        .list_schedules()
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.name == name)
        .unwrap();
    assert!(
        schedule.next_run_at > Utc::now(),
        "schedule advanced to its next tick"
    );
    store.delete_schedule(&name).await.unwrap();
}

#[tokio::test]
async fn delays_are_measured_by_the_database_clock() {
    let store = store().await;
    let q = queue();
    let delay = Duration::from_secs(60);
    let one = store
        .enqueue(NewJob::new(&q, "k", json!({})).delay(delay))
        .await
        .unwrap()
        .into_job();
    assert_eq!(one.run_at - one.created_at, chrono::Duration::seconds(60));

    store
        .enqueue_many(vec![
            NewJob::new(&q, "k", json!({})).delay(delay),
            NewJob::new(&q, "k", json!({})),
        ])
        .await
        .unwrap();
    let claimed = store.claim(&q, "w", 10, LEASE).await.unwrap();
    assert_eq!(claimed.len(), 1, "only the undelayed batch job is ready");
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

    let week = Duration::from_secs(7 * 24 * 3600);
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

#[tokio::test]
async fn invalid_input_never_reaches_the_database() {
    let store = store().await;
    let result = store
        .enqueue(NewJob::new("Bad Queue!", "k", json!({})))
        .await;
    assert!(matches!(result, Err(CoreError::Validation(_))));
}

/// Awaits spawned tasks and returns their outputs, propagating panics.
async fn futures_join<T: Send + 'static>(
    tasks: impl IntoIterator<Item = tokio::task::JoinHandle<T>>,
) -> Vec<T> {
    let mut out = Vec::new();
    for task in tasks {
        out.push(task.await.expect("task panicked"));
    }
    out
}
