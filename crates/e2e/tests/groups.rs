//! Groups: filter, count, cancel and retry the jobs that belong together.

use axum::http::StatusCode;
use conveyor_core::{FailureOutcome, JobState, JobStore, ListFilter, NewJob};
use conveyor_e2e::http::{app, call};
use conveyor_e2e::{LEASE, queue, store};
use conveyor_postgres::PgJobStore;
use serde_json::json;
use uuid::Uuid;

async fn add(store: &PgJobStore, q: &str, group: &str, n: usize) -> Vec<Uuid> {
    let mut ids = Vec::new();
    for _ in 0..n {
        let job = NewJob::new(q, "k", json!({})).group_key(group);
        ids.push(store.enqueue(job).await.unwrap().into_job().id);
    }
    ids
}

#[tokio::test]
async fn a_group_is_listed_newest_first_across_states_and_pages() {
    let store = store().await;
    let q = queue();
    let mut expected = add(&store, &q, "a", 5).await;
    add(&store, &q, "b", 3).await;
    // spread group `a` over three states
    store.cancel(expected[1]).await.unwrap();
    let mut a = Vec::new();
    while a.len() < 2 {
        let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
        a.push(job);
    }
    store.complete(a[0].lease().unwrap()).await.unwrap();
    expected.reverse();

    let mut filter = ListFilter {
        queue: Some(q.clone()),
        group_key: Some("a".into()),
        limit: 2,
        ..Default::default()
    };
    let mut seen = Vec::new();
    loop {
        let page = store.list(filter.clone()).await.unwrap();
        let Some(last) = page.last() else { break };
        filter.before = Some(last.into());
        seen.extend(page.iter().map(|job| job.id));
    }
    assert_eq!(seen, expected);

    filter.before = None;
    filter.state = Some(JobState::Cancelled);
    let cancelled = store.list(filter.clone()).await.unwrap();
    assert_eq!(cancelled.len(), 1);
    filter.queue = None;
    assert!(store.list(filter).await.is_err(), "a group needs its queue");
}

#[tokio::test]
async fn cancelling_a_group_leaves_the_others_alone() {
    let store = store().await;
    let q = queue();
    add(&store, &q, "a", 1).await;
    let running = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
    add(&store, &q, "a", 3).await;
    add(&store, &q, "b", 2).await;

    let done = store.cancel_group(&q, "a").await.unwrap();
    assert_eq!((done.changed, done.requested, done.more), (3, 1, false));
    // the running job is asked once
    let again = store.cancel_group(&q, "a").await.unwrap();
    assert_eq!((again.changed, again.requested), (0, 0));
    assert!(
        store
            .get(running.id)
            .await
            .unwrap()
            .cancel_requested_at
            .is_some()
    );
    let a = store.group_stats(&q, "a").await.unwrap();
    assert_eq!((a.available, a.running, a.cancelled), (0, 1, 3));
    let b = store.group_stats(&q, "b").await.unwrap();
    assert_eq!((b.available, b.cancelled), (2, 0));
}

#[tokio::test]
async fn retrying_a_group_requeues_only_its_dead_jobs() {
    let store = store().await;
    let q = queue();
    add(&store, &q, "a", 2).await;
    add(&store, &q, "b", 1).await;
    for job in store.claim(&q, "w", 3, LEASE).await.unwrap() {
        let lease = job.lease().unwrap();
        store.fail(lease, "x", FailureOutcome::Dead).await.unwrap();
    }
    add(&store, &q, "a", 1).await;
    assert_eq!(store.retry_group(&q, "a").await.unwrap().changed, 2);
    let a = store.group_stats(&q, "a").await.unwrap();
    assert_eq!((a.available, a.dead), (3, 0));
    assert_eq!(store.group_stats(&q, "b").await.unwrap().dead, 1);
    let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
    assert_eq!(job.attempt, 1);
}

#[tokio::test]
async fn groups_work_over_http() {
    let (app, _) = app().await;
    let q = queue();
    let group = "tenant 7/é";
    let encoded = "tenant%207%2F%C3%A9";
    let body = json!({"jobs": [
        {"queue": q, "kind": "k", "group_key": group},
        {"queue": q, "kind": "k"},
    ]});
    let reply = call(&app, "POST", "/v1/jobs/batch", Some(body), &[]).await;
    assert_eq!(reply.status, StatusCode::OK);

    let uri = format!("/v1/jobs?queue={q}&group_key={encoded}");
    let page = call(&app, "GET", &uri, None, &[]).await;
    assert_eq!(page.body["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(page.body["jobs"][0]["group_key"], group);
    let uri = format!("/v1/jobs?group_key={encoded}");
    let alone = call(&app, "GET", &uri, None, &[]).await;
    assert_eq!(alone.status, StatusCode::BAD_REQUEST);

    let base = format!("/v1/queues/{q}/groups/{encoded}");
    let done = call(&app, "POST", &format!("{base}/cancel"), None, &[]).await;
    assert_eq!(done.body["changed"], 1);
    let stats = call(&app, "GET", &format!("{base}/stats"), None, &[]).await;
    assert_eq!(stats.body["cancelled"], 1);
    let retried = call(&app, "POST", &format!("{base}/retry"), None, &[]).await;
    assert_eq!(retried.body["changed"], 0);

    let bad = json!({"queue": q, "kind": "k", "group_key": ""});
    let reply = call(&app, "POST", "/v1/jobs", Some(bad), &[]).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
}
