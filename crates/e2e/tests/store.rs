//! The `PgJobStore` contract, tested against a real Postgres: enqueue, claim,
//! ordering and validation. Leases and outcomes are in `lease.rs`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{ClaimRequest, CoreError, JobState, JobStore, NewJob};
use conveyor_e2e::{LEASE, futures_join, queue, store};
use serde_json::json;
use time::OffsetDateTime;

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
    assert!(job.lease_expires_at.unwrap() > OffsetDateTime::now_utc());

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

    // one at a time must give the same order.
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
        .enqueue(
            NewJob::new(&q, "k", json!({}))
                .run_at(OffsetDateTime::now_utc() + time::Duration::hours(1)),
        )
        .await
        .unwrap();
    assert_eq!(store.claim(&q, "w", 10, LEASE).await.unwrap(), vec![]);
    let stats = store.stats(&q).await.unwrap();
    assert_eq!((stats.ready, stats.scheduled), (0, 1));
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
    assert_eq!(one.run_at - one.created_at, time::Duration::seconds(60));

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
async fn invalid_input_never_reaches_the_database() {
    let store = store().await;
    let result = store
        .enqueue(NewJob::new("Bad Queue!", "k", json!({})))
        .await;
    assert!(matches!(result, Err(CoreError::Validation(_))));
}

#[tokio::test]
async fn claim_kinds_leases_only_the_named_kinds() {
    let store = store().await;
    let q = queue();
    for kind in ["email.send", "pdf.render", "email.send"] {
        store
            .enqueue(NewJob::new(&q, kind, json!({})))
            .await
            .unwrap();
    }
    let kinds = vec!["email.send".to_owned()];
    let claimed = store
        .claim_with(ClaimRequest {
            kinds: Some(&kinds),
            ..claim_of(&q, 10)
        })
        .await
        .unwrap()
        .jobs;
    assert_eq!(claimed.len(), 2);
    assert!(claimed.iter().all(|job| job.kind == "email.send"));
    let rest = store.claim(&q, "w", 10, LEASE).await.unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].kind, "pdf.render");
}

fn claim_of(queue: &str, limit: u32) -> ClaimRequest<'_> {
    ClaimRequest {
        queue,
        worker_id: "w",
        kinds: None,
        limit,
        oldest: 0,
        lease_for: LEASE,
    }
}

#[tokio::test]
async fn reserved_slots_go_to_the_oldest_jobs_whatever_their_priority() {
    let store = store().await;
    let q = queue();
    let low = NewJob::new(&q, "low", json!({})).priority(-50);
    store.enqueue(low).await.unwrap();
    for _ in 0..20 {
        let urgent = NewJob::new(&q, "urgent", json!({})).priority(50);
        store.enqueue(urgent).await.unwrap();
    }
    let strict = store.claim_with(claim_of(&q, 5)).await.unwrap().jobs;
    assert!(strict.iter().all(|job| job.kind == "urgent"));

    let fair = ClaimRequest {
        oldest: 1,
        ..claim_of(&q, 5)
    };
    let mixed = store.claim_with(fair.clone()).await.unwrap().jobs;
    assert_eq!(mixed.len(), 5, "reserved slots count towards the limit");
    assert_eq!(mixed.iter().filter(|job| job.kind == "low").count(), 1);

    // with nothing old left, the reserved slot is not wasted
    assert_eq!(store.claim_with(fair).await.unwrap().jobs.len(), 5);
}
