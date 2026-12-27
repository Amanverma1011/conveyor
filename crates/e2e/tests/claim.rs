//! Claiming several kinds at once: merged by priority, never twice, never missed.

use std::collections::HashSet;
use std::sync::Arc;

use conveyor_core::{ClaimRequest, JobStore, NewJob};
use conveyor_e2e::{LEASE, futures_join, queue, store};
use serde_json::json;

fn request<'a>(q: &'a str, kinds: &'a [String], limit: u32, oldest: u32) -> ClaimRequest<'a> {
    ClaimRequest {
        queue: q,
        worker_id: "w",
        kinds: Some(kinds),
        limit,
        oldest,
        lease_for: LEASE,
    }
}

#[tokio::test]
async fn kinds_are_merged_by_priority_then_age() {
    let store = store().await;
    let q = queue();
    for (kind, priority) in [("a", 0), ("b", 5), ("c", 9), ("a", 7), ("b", 0), ("x", 50)] {
        let job = NewJob::new(&q, kind, json!({})).priority(priority);
        store.enqueue(job).await.unwrap();
    }
    let kinds: Vec<String> = ["a", "b", "c", "none"].map(String::from).into();
    let mut seen = Vec::new();
    for limit in [3, 2, 5] {
        let jobs = store
            .claim_with(request(&q, &kinds, limit, 0))
            .await
            .unwrap()
            .jobs;
        seen.extend(jobs.into_iter().map(|j| (j.kind, j.priority)));
    }
    let expected = [("c", 9), ("a", 7), ("b", 5), ("a", 0), ("b", 0)];
    assert_eq!(seen, expected.map(|(k, p)| (k.to_owned(), p)));
}

#[tokio::test]
async fn concurrent_claims_of_many_kinds_take_every_job_once() {
    let store = Arc::new(store().await);
    let q = queue();
    let kinds: Arc<Vec<String>> = Arc::new((0..5).map(|k| format!("k{k}")).collect());
    let total = 1_000;
    let jobs = (0..total)
        .map(|i| NewJob::new(&q, &kinds[i % 5], json!({})).priority(i16::from(i % 3 == 0)))
        .collect();
    store.enqueue_many(jobs).await.unwrap();

    let claimers = (0..12).map(|_| {
        let (store, q, kinds) = (Arc::clone(&store), q.clone(), Arc::clone(&kinds));
        tokio::spawn(async move {
            let mut seen = Vec::new();
            loop {
                let jobs = store
                    .claim_with(request(&q, &kinds, 16, 2))
                    .await
                    .unwrap()
                    .jobs;
                assert!(jobs.len() <= 16);
                if jobs.is_empty() {
                    return seen;
                }
                for job in jobs {
                    // left leased, they would keep every other test's reaper busy
                    store.complete(job.lease().unwrap()).await.unwrap();
                    seen.push(job.id);
                }
            }
        })
    });
    let seen: Vec<_> = futures_join(claimers).await.concat();
    assert_eq!(seen.len(), total);
    assert_eq!(seen.iter().collect::<HashSet<_>>().len(), total);
}
