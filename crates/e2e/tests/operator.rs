//! Operator actions and counted totals, on the store and through the API.

use std::time::Duration;

use axum::http::StatusCode;
use conveyor_core::{
    ClaimRequest, CoreError, DeadAction, DeadJobs, FailureOutcome, JobState, JobStore, ListFilter,
    NewCronSchedule, NewJob, OperatorStore, RetryPolicy, limits,
};
use conveyor_e2e::http::{app, call};
use conveyor_e2e::{LEASE, futures_join, make_schedule_due, private_store, queue, store};
use conveyor_postgres::PgJobStore;
use serde_json::json;
use uuid::Uuid;

async fn claim_one(store: &PgJobStore, q: &str) -> conveyor_core::Job {
    store.claim(q, "w", 1, LEASE).await.unwrap().remove(0)
}

/// Enqueues and kills one job per kind given.
async fn dead(store: &PgJobStore, q: &str, kinds: &[&str]) -> Vec<Uuid> {
    let mut ids = Vec::new();
    for kind in kinds {
        store
            .enqueue(NewJob::new(q, *kind, json!({})))
            .await
            .unwrap();
        let job = claim_one(store, q).await;
        let lease = job.lease().unwrap();
        store
            .fail(lease, "broken", FailureOutcome::Dead)
            .await
            .unwrap();
        ids.push(job.id);
    }
    ids
}

fn all_dead(q: &str) -> DeadJobs {
    DeadJobs {
        queue: q.into(),
        kind: None,
        group_key: None,
        ids: None,
    }
}

#[tokio::test]
async fn totals_follow_every_way_an_attempt_ends_and_the_purge() {
    let store = private_store().await;
    let q = "totals";
    for _ in 0..6 {
        store.enqueue(NewJob::new(q, "k", json!({}))).await.unwrap();
    }
    for _ in 0..3 {
        let job = claim_one(&store, q).await;
        store.complete(job.lease().unwrap()).await.unwrap();
    }
    let failed = claim_one(&store, q).await;
    let outcome = FailureOutcome::RetryAfter(Duration::from_secs(600));
    store
        .fail(failed.lease().unwrap(), "x", outcome)
        .await
        .unwrap();
    let stopped = claim_one(&store, q).await;
    store.cancel(stopped.id).await.unwrap();
    store
        .finish_cancelled(stopped.lease().unwrap())
        .await
        .unwrap();
    store.claim(q, "w", 1, Duration::ZERO).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        store
            .reap_expired(&RetryPolicy::default(), 10)
            .await
            .unwrap(),
        1
    );

    let totals = store.totals().await.unwrap();
    let (name, totals) = &totals[0];
    assert_eq!(name, q);
    assert_eq!((totals.succeeded, totals.failed), (3, 1));
    assert_eq!((totals.expired, totals.cancelled), (1, 1));
    let stats = store.stats(q).await.unwrap();
    assert_eq!((stats.succeeded, stats.cancelled), (3, 1));

    tokio::time::sleep(Duration::from_millis(20)).await;
    store.purge_finished(Duration::ZERO, 100).await.unwrap();
    let stats = store.stats(q).await.unwrap();
    assert_eq!((stats.succeeded, stats.cancelled), (0, 0));
    let after = store.totals().await.unwrap();
    assert_eq!(after[0].1.succeeded, 3, "a purge must not lower the total");
}

#[tokio::test]
async fn completions_written_together_are_checked_one_by_one() {
    let store = store().await;
    let q = queue();
    let jobs = (0..200).map(|_| NewJob::new(&q, "k", json!({}))).collect();
    store.enqueue_many(jobs).await.unwrap();
    let claimed = store
        .claim_with(ClaimRequest {
            queue: &q,
            worker_id: "w",
            kinds: None,
            limit: 200,
            oldest: 0,
            lease_for: LEASE,
        })
        .await
        .unwrap()
        .jobs;
    assert_eq!(claimed.len(), 200);
    // every third job was taken over by someone else
    let lost: Vec<Uuid> = claimed.iter().step_by(3).map(|job| job.id).collect();
    sqlx::query("update jobs set lease_token = gen_random_uuid() where id = any ($1)")
        .bind(&lost)
        .execute(store.pool())
        .await
        .unwrap();
    // one more is locked by another transaction for a moment
    let locked = claimed[1].id;
    let mut blocker = store.pool().begin().await.unwrap();
    sqlx::query("select 1 from jobs where id = $1 for update")
        .bind(locked)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let unlock = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        blocker.rollback().await.unwrap();
    });
    let results = futures_join(claimed.iter().map(|job| {
        let (store, id, lease) = (store.clone(), job.id, job.lease().unwrap());
        tokio::spawn(async move { (id, store.complete(lease).await) })
    }))
    .await;
    unlock.await.unwrap();
    for (id, result) in results {
        let state = store.get(id).await.unwrap().state;
        if lost.contains(&id) {
            assert!(matches!(result, Err(CoreError::LeaseLost)), "{result:?}");
            assert_eq!(state, JobState::Running);
        } else {
            assert!(result.is_ok(), "{result:?}");
            assert_eq!(state, JobState::Succeeded);
            assert_eq!(store.attempts(id).await.unwrap().len(), 1);
        }
    }
}

#[tokio::test]
async fn dead_jobs_are_changed_only_as_picked() {
    let store = store().await;
    let q = queue();
    let ids = dead(&store, &q, &["a", "a", "b", "b"]).await;
    let other = queue();
    let foreign = dead(&store, &other, &["a"]).await;

    // an id of another queue is not touched
    let picked = DeadJobs {
        ids: Some(vec![ids[0], foreign[0]]),
        ..all_dead(&q)
    };
    assert_eq!(store.count_dead(&picked).await.unwrap(), 1);
    let change = store.change_dead(&picked, DeadAction::Retry).await.unwrap();
    assert_eq!((change.changed, change.more), (1, false));
    let job = store.get(ids[0]).await.unwrap();
    assert_eq!((job.state, job.attempt), (JobState::Available, 0));

    let kind = DeadJobs {
        kind: Some("b".into()),
        ..all_dead(&q)
    };
    let change = store.change_dead(&kind, DeadAction::Cancel).await.unwrap();
    assert_eq!(change.changed, 2);
    assert_eq!(store.get(ids[1]).await.unwrap().state, JobState::Dead);
    assert_eq!(store.get(ids[2]).await.unwrap().state, JobState::Cancelled);
    assert_eq!(store.get(foreign[0]).await.unwrap().state, JobState::Dead);

    // picking nothing changes nothing
    let nothing = DeadJobs {
        ids: Some(vec![]),
        ..all_dead(&q)
    };
    assert_eq!(store.count_dead(&nothing).await.unwrap(), 0);

    // a single dead job can be cancelled too
    let job = store.cancel(ids[1]).await.unwrap();
    assert_eq!(job.state, JobState::Cancelled);
}

#[tokio::test]
async fn a_schedule_can_be_paused_resumed_and_run_now() {
    let (app, store) = app().await;
    let q = queue();
    let name = format!("s-{q}");
    let schedule = NewCronSchedule::new(&name, &q, "k", json!({ "n": 1 }), "0 0 1 1 *");
    store.upsert_schedule(schedule).await.unwrap();
    let path = |action: &str| format!("/v1/schedules/{name}/{action}");

    let paused = call(&app, "POST", &path("pause"), None, &[]).await;
    assert_eq!(paused.body["enabled"], false);
    make_schedule_due(&store, &name).await;
    store.enqueue_due_cron(100).await.unwrap();
    assert_eq!(store.gauges(&q).await.unwrap().ready, 0);

    // the tick missed while paused does not fire
    let resumed = call(&app, "POST", &path("resume"), None, &[]).await;
    assert_eq!(resumed.body["enabled"], true);
    store.enqueue_due_cron(100).await.unwrap();
    assert_eq!(store.gauges(&q).await.unwrap().ready, 0);

    let ran = call(&app, "POST", &path("run"), None, &[]).await;
    assert_eq!(ran.status, StatusCode::CREATED);
    assert_eq!(ran.body["payload"], json!({ "n": 1 }));
    assert_eq!(store.gauges(&q).await.unwrap().ready, 1);
    let missing = call(&app, "POST", "/v1/schedules/nope/run", None, &[]).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn jitter_delays_each_tick_by_a_random_time() {
    let store = store().await;
    let q = queue();
    let mut waits = Vec::new();
    for n in 0..12 {
        let name = format!("j{n}-{q}");
        let schedule = NewCronSchedule {
            jitter_secs: 10,
            ..NewCronSchedule::new(&name, &q, "k", json!({}), "0 0 1 1 *")
        };
        store.upsert_schedule(schedule).await.unwrap();
        make_schedule_due(&store, &name).await;
    }
    store.enqueue_due_cron(1_000).await.unwrap();
    let filter = ListFilter {
        queue: Some(q.clone()),
        limit: limits::MAX_LIST_LIMIT,
        ..ListFilter::default()
    };
    for job in store.list(filter).await.unwrap() {
        waits.push((job.run_at - job.created_at).as_seconds_f64());
    }
    assert_eq!(waits.len(), 12);
    assert!(waits.iter().all(|w| (0.0..=10.0).contains(w)), "{waits:?}");
    // twelve draws from ten seconds are all within half a second once in 10^14 runs
    let spread =
        waits.iter().copied().fold(0.0, f64::max) - waits.iter().copied().fold(10.0, f64::min);
    assert!(spread > 0.5, "{waits:?}");
    let too_long = NewCronSchedule {
        jitter_secs: 11,
        ..NewCronSchedule::new("x", &q, "k", json!({}), "* * * * *")
    };
    assert!(store.upsert_schedule(too_long).await.is_err());
}

#[tokio::test]
async fn jobs_can_be_searched_by_kind() {
    let (app, store) = app().await;
    let q = queue();
    for kind in ["a", "b", "a"] {
        store
            .enqueue(NewJob::new(&q, kind, json!({})))
            .await
            .unwrap();
    }
    let found = call(
        &app,
        "GET",
        &format!("/v1/jobs?queue={q}&kind=a"),
        None,
        &[],
    )
    .await;
    assert_eq!(found.body["jobs"].as_array().unwrap().len(), 2);
    let no_queue = call(&app, "GET", "/v1/jobs?kind=a", None, &[]).await;
    assert_eq!(no_queue.status, StatusCode::BAD_REQUEST);
}
