//! Pausing a queue, a kind or a group while workers run.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use conveyor_core::{JobState, JobStore, NewJob, PauseTarget};
use conveyor_e2e::http::{app, call};
use conveyor_e2e::{LEASE, config, private_store, queue, start, store, wait_for_state};
use conveyor_runtime::{CancellationToken, Handlers, WorkerConfig};
use serde_json::json;

#[tokio::test]
async fn a_pause_holds_back_exactly_its_target() {
    let store = store().await;
    let q = queue();
    for target in [
        PauseTarget::Queue,
        PauseTarget::Kind("a".into()),
        PauseTarget::Group("g".into()),
    ] {
        store.pause(&q, &target).await.unwrap();
        store.pause(&q, &target).await.unwrap();
        for job in [
            NewJob::new(&q, "a", json!({})),
            NewJob::new(&q, "b", json!({})),
            NewJob::new(&q, "b", json!({})).group_key("g"),
            NewJob::new(&q, "b", json!({})).group_key("other"),
        ] {
            store.enqueue(job).await.unwrap();
        }
        let free = store.claim(&q, "w", 10, LEASE).await.unwrap();
        let held = match target {
            PauseTarget::Queue => 4,
            PauseTarget::Kind(_) | PauseTarget::Group(_) => 1,
        };
        assert_eq!(free.len(), 4 - held, "{target:?}");
        let waiting = i64::try_from(held).unwrap();
        let gauges = store.gauges(&q).await.unwrap();
        assert_eq!((gauges.ready, gauges.paused), (0, waiting));
        assert_eq!(gauges.oldest_ready_age_secs, None);

        store.resume(&q, &target).await.unwrap();
        store.resume(&q, &target).await.unwrap();
        let gauges = store.gauges(&q).await.unwrap();
        assert_eq!((gauges.ready, gauges.paused), (waiting, 0));
        let rest = store.claim(&q, "w", 10, LEASE).await.unwrap();
        assert_eq!(rest.len(), held, "{target:?}");
    }
}

#[tokio::test]
async fn a_paused_group_is_parked_and_comes_back() {
    let store = private_store().await;
    let grouped = |group: &str| NewJob::new("q", "k", json!({})).group_key(group);
    let jobs = (0..10).map(|_| grouped("g")).collect();
    store.enqueue_many(jobs).await.unwrap();
    store.enqueue(grouped("other")).await.unwrap();
    let group = PauseTarget::Group("g".into());
    store.pause("q", &group).await.unwrap();
    // in batches, and only once
    assert_eq!(store.settle_pauses(6).await.unwrap(), 6);
    assert_eq!(store.settle_pauses(6).await.unwrap(), 4);
    assert_eq!(store.settle_pauses(6).await.unwrap(), 0);
    let late = store.enqueue(grouped("g")).await.unwrap().into_job();
    let gauges = store.gauges("q").await.unwrap();
    assert_eq!((gauges.ready, gauges.paused), (1, 11));
    let claimed = store.claim("q", "w", 20, LEASE).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].group_key.as_deref(), Some("other"));

    // parked jobs can still be cancelled and counted
    let stats = store.group_stats("q", "g").await.unwrap();
    assert_eq!(stats.available, 11);
    store.cancel(late.id).await.unwrap();

    store.resume("q", &group).await.unwrap();
    assert_eq!(store.settle_pauses(6).await.unwrap(), 0);
    let back = store.claim("q", "w", 20, LEASE).await.unwrap();
    assert_eq!(back.len(), 10);
}

#[tokio::test]
async fn a_running_worker_follows_a_pause_and_a_resume() {
    let store = Arc::new(store().await);
    let q = queue();
    let handlers = Handlers::new().register("k", |_| async { Ok(()) });
    let shutdown = CancellationToken::new();
    let config = WorkerConfig {
        // so only the notification can explain a quick resume
        poll_interval: Duration::from_secs(20),
        ..config(&q, "w")
    };
    let worker = start(&store, handlers, config, &shutdown);
    let enqueue = || async {
        let job = NewJob::new(&q, "k", json!({}));
        store.enqueue(job).await.unwrap().into_job().id
    };
    // the first job also proves the listener is up
    tokio::time::sleep(Duration::from_millis(300)).await;
    let first = enqueue().await;
    wait_for_state(&store, first, JobState::Succeeded, Duration::from_secs(5)).await;

    store.pause(&q, &PauseTarget::Queue).await.unwrap();
    let held = enqueue().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(store.get(held).await.unwrap().state, JobState::Available);

    let resumed = Instant::now();
    store.resume(&q, &PauseTarget::Queue).await.unwrap();
    wait_for_state(&store, held, JobState::Succeeded, Duration::from_secs(5)).await;
    assert!(resumed.elapsed() < Duration::from_secs(5));
    shutdown.cancel();
    worker.await.unwrap();
}

#[tokio::test]
async fn controls_work_over_http() {
    let (app, _) = app().await;
    let q = queue();
    let base = format!("/v1/queues/{q}");
    let post = |path: &str| {
        let (app, uri) = (app.clone(), format!("{base}/{path}"));
        async move { call(&app, "POST", &uri, None, &[]).await.status }
    };
    for path in ["pause", "kinds/mail%2Fsend/pause", "groups/t%201/pause"] {
        assert_eq!(post(path).await, StatusCode::NO_CONTENT, "{path}");
    }
    let limits = format!("{base}/kinds/mail%2Fsend/limits");
    let body = json!({"rate_per_sec": 2.5, "max_running": 4});
    let set = call(&app, "PUT", &limits, Some(body), &[]).await;
    assert_eq!(set.status, StatusCode::OK);
    assert_eq!(set.body["burst"], 3);

    let controls = call(&app, "GET", &format!("{base}/controls"), None, &[]).await;
    assert_eq!(
        controls.body,
        json!({
            "queue": q,
            "paused": true,
            "paused_kinds": ["mail/send"],
            "paused_groups": ["t 1"],
            "limits": [{"kind": "mail/send", "rate_per_sec": 2.5, "burst": 3, "max_running": 4}],
        })
    );

    for body in [
        json!({}),
        json!({"rate_per_sec": 0}),
        json!({"burst": 5, "max_running": 1}),
        json!({"max_running": 1, "nope": 1}),
    ] {
        let reply = call(&app, "PUT", &limits, Some(body.clone()), &[]).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{body}");
    }
    let removed = call(&app, "DELETE", &limits, None, &[]).await;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    let again = call(&app, "DELETE", &limits, None, &[]).await;
    assert_eq!(again.status, StatusCode::NOT_FOUND);
    for path in ["resume", "kinds/mail%2Fsend/resume", "groups/t%201/resume"] {
        assert_eq!(post(path).await, StatusCode::NO_CONTENT, "{path}");
    }
    let controls = call(&app, "GET", &format!("{base}/controls"), None, &[]).await;
    assert_eq!(controls.body["paused"], false);
    assert_eq!(controls.body["paused_groups"], json!([]));
}
