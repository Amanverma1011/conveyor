//! Rate and concurrency limits per kind hold over all workers together.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use conveyor_core::{ClaimRequest, Claimed, JobState, JobStore, KindLimit, NewJob};
use conveyor_e2e::{LEASE, config, futures_join, queue, start, store};
use conveyor_postgres::PgJobStore;
use conveyor_runtime::{CancellationToken, Handlers};
use serde_json::json;

fn limit(rate_per_sec: Option<f64>, burst: Option<i32>, max_running: Option<i32>) -> KindLimit {
    KindLimit {
        kind: "limited".into(),
        rate_per_sec,
        burst,
        max_running,
    }
}

async fn add(store: &PgJobStore, q: &str, kind: &str, n: usize) {
    let jobs = (0..n).map(|_| NewJob::new(q, kind, json!({}))).collect();
    store.enqueue_many(jobs).await.unwrap();
}

async fn take(store: &PgJobStore, q: &str, kinds: &[String], want: u32) -> Claimed {
    let request = ClaimRequest {
        queue: q,
        worker_id: "w",
        kinds: Some(kinds),
        limit: want,
        oldest: 1,
        lease_for: LEASE,
    };
    store.claim_with(request).await.unwrap()
}

fn kinds() -> Vec<String> {
    ["free", "limited"].map(String::from).into()
}

#[tokio::test]
async fn claims_from_many_workers_never_exceed_max_running() {
    let store = store().await;
    let q = queue();
    store
        .set_kind_limit(&q, limit(None, None, Some(7)))
        .await
        .unwrap();
    add(&store, &q, "limited", 300).await;
    let mut finished = 0;
    while finished < 300 {
        // all at the same moment, each like a process of its own
        let start = Arc::new(tokio::sync::Barrier::new(8));
        let claims = (0..8).map(|_| {
            let store = PgJobStore::new(store.pool().clone());
            let (q, start) = (q.clone(), Arc::clone(&start));
            tokio::spawn(async move {
                start.wait().await;
                take(&store, &q, &kinds(), 5).await.jobs
            })
        });
        let running = futures_join(claims).await.concat();
        assert_eq!(running.len(), 7, "exactly the limit runs at once");
        for job in running {
            store.complete(job.lease().unwrap()).await.unwrap();
            finished += 1;
        }
        let left = store.gauges(&q).await.unwrap().ready;
        if left < 7 {
            break;
        }
    }
}

#[tokio::test]
async fn claims_from_many_workers_never_exceed_the_rate() {
    let store = Arc::new(store().await);
    let q = queue();
    add(&store, &q, "limited", 500).await;
    let started = Instant::now();
    store
        .set_kind_limit(&q, limit(Some(40.0), Some(10), None))
        .await
        .unwrap();
    let taken = Arc::new(AtomicUsize::new(0));
    let workers = (0..10).map(|_| {
        let store = PgJobStore::new(store.pool().clone());
        let (q, taken) = (q.clone(), Arc::clone(&taken));
        tokio::spawn(async move {
            while started.elapsed() < Duration::from_secs(2) {
                let claimed = take(&store, &q, &kinds(), 8).await;
                taken.fetch_add(claimed.jobs.len(), Ordering::SeqCst);
                if claimed.jobs.is_empty() {
                    let wait = claimed.retry_in.expect("jobs are ready but held back");
                    assert!(wait <= Duration::from_millis(25), "{wait:?}");
                    tokio::time::sleep(wait).await;
                }
            }
        })
    });
    futures_join(workers).await;
    let allowed = 10.0 + 40.0 * started.elapsed().as_secs_f64();
    let taken = taken.load(Ordering::SeqCst) as f64;
    assert!(taken <= allowed, "{taken} started, {allowed:.1} allowed");
    assert!(taken >= 60.0, "only {taken} started: the rate is not used");
}

#[tokio::test]
async fn other_kinds_are_not_held_back() {
    let store = store().await;
    let q = queue();
    store
        .set_kind_limit(&q, limit(Some(0.001), Some(1), None))
        .await
        .unwrap();
    let urgent = (0..5)
        .map(|_| NewJob::new(&q, "limited", json!({})).priority(50))
        .collect();
    store.enqueue_many(urgent).await.unwrap();
    add(&store, &q, "free", 6).await;
    let mut taken = Vec::new();
    let nothing = loop {
        let claimed = take(&store, &q, &kinds(), 4).await;
        if claimed.jobs.is_empty() {
            break claimed;
        }
        taken.extend(claimed.jobs.into_iter().map(|job| job.kind));
    };
    assert_eq!(taken[0], "limited", "it had a token and goes first");
    assert_eq!(taken[1..], ["free"; 6]);
    assert!(nothing.retry_in.is_some());
    // saving the limit again must not hand out a new burst
    store
        .set_kind_limit(&q, limit(Some(0.001), Some(1), Some(100)))
        .await
        .unwrap();
    assert_eq!(take(&store, &q, &kinds(), 4).await.jobs, []);

    store.clear_kind_limit(&q, "limited").await.unwrap();
    assert_eq!(take(&store, &q, &kinds(), 10).await.jobs.len(), 4);
    assert!(store.clear_kind_limit(&q, "limited").await.is_err());
}

/// A worker with free slots must not sleep a whole poll interval between two jobs of a
/// kind that may run only once at a time.
#[tokio::test]
async fn a_worker_uses_its_only_slot_again_at_once() {
    let store = Arc::new(store().await);
    let q = queue();
    store
        .set_kind_limit(&q, limit(None, None, Some(1)))
        .await
        .unwrap();
    add(&store, &q, "limited", 20).await;
    let handlers = Handlers::new().register("limited", |_| async { Ok(()) });
    let shutdown = CancellationToken::new();
    let config = conveyor_runtime::WorkerConfig {
        poll_interval: Duration::from_secs(5),
        ..config(&q, "w")
    };
    let started = Instant::now();
    let worker = start(&store, handlers, config, &shutdown);
    while store.stats(&q).await.unwrap().succeeded < 20 {
        assert!(started.elapsed() < Duration::from_secs(8), "too slow");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown.cancel();
    worker.await.unwrap();
    let jobs = store
        .list(conveyor_core::ListFilter {
            queue: Some(q),
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(jobs.iter().all(|job| job.state == JobState::Succeeded));
}
