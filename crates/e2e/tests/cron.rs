//! Cron schedules against a real Postgres.

use std::sync::Arc;
use std::time::Duration;

use chrono::{Datelike, Utc, Weekday};
use conveyor_core::{JobStore, ListFilter, NewCronSchedule};
use conveyor_postgres::PgJobStore;
use serde_json::json;
use uuid::Uuid;

use conveyor_e2e::{futures_join, make_schedule_due, queue, store};

fn schedule(cron: &str) -> NewCronSchedule {
    NewCronSchedule {
        name: format!("sched-{}", Uuid::new_v4().simple()),
        queue: queue(),
        kind: "report.build".into(),
        payload: json!({}),
        cron: cron.into(),
        enabled: true,
    }
}

/// Runs the scheduler until `queue` has a job and returns how many it has. Tests
/// in this file run in parallel, so another test's scheduler call may be the one
/// that fires this test's schedule.
async fn fire_until_enqueued(store: &PgJobStore, queue: &str) -> usize {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        store.enqueue_due_cron(1_000).await.unwrap();
        let filter = ListFilter {
            queue: Some(queue.to_owned()),
            limit: 10,
            ..Default::default()
        };
        let jobs = store.list(filter).await.unwrap();
        if !jobs.is_empty() || tokio::time::Instant::now() > deadline {
            return jobs.len();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn weekday_schedules_never_fire_on_a_weekend() {
    let store = store().await;
    let saved = store
        .upsert_schedule(schedule("0 9 * * 1-5"))
        .await
        .unwrap();
    assert_eq!(
        saved.cron, "0 9 * * 1-5",
        "the client's expression is shown"
    );
    assert!(
        !matches!(saved.next_run_at.weekday(), Weekday::Sat | Weekday::Sun),
        "next run {} is on a weekend",
        saved.next_run_at
    );

    let sunday = store.upsert_schedule(schedule("0 9 * * 0")).await.unwrap();
    assert_eq!(sunday.next_run_at.weekday(), Weekday::Sun);
}

#[tokio::test]
async fn legacy_rows_show_their_stored_expression() {
    let store = store().await;
    let name = format!("legacy-{}", Uuid::new_v4().simple());
    sqlx::query(
        "insert into cron_schedules (name, queue, kind, cron, next_run_at) values ($1, $2, 'k', '0 0 9 * * 1-5', now())",
    )
    .bind(&name)
    .bind(queue())
    .execute(store.pool())
    .await
    .unwrap();

    let listed = store.list_schedules().await.unwrap();
    let legacy = listed.iter().find(|s| s.name == name).unwrap();
    assert_eq!(legacy.cron, "0 0 9 * * 1-5");
    store.delete_schedule(&name).await.unwrap();
}

#[tokio::test]
async fn re_saving_an_unchanged_schedule_keeps_a_due_tick() {
    let store = store().await;
    let new = schedule("0 2 * * *");
    store.upsert_schedule(new.clone()).await.unwrap();
    make_schedule_due(&store, &new.name).await;

    // a parallel test's scheduler may fire the tick before the re-save; either way
    // the tick must end up as exactly one job
    store.upsert_schedule(new.clone()).await.unwrap();
    assert_eq!(
        fire_until_enqueued(&store, &new.queue).await,
        1,
        "the due tick was dropped"
    );

    make_schedule_due(&store, &new.name).await;
    let changed = NewCronSchedule {
        cron: "0 3 * * *".into(),
        ..new.clone()
    };
    let changed = store.upsert_schedule(changed).await.unwrap();
    assert!(
        changed.next_run_at > chrono::Utc::now(),
        "a new cron recomputes the next run"
    );
    store.delete_schedule(&new.name).await.unwrap();
}

#[tokio::test]
async fn a_schedule_that_cannot_fire_does_not_block_the_others() {
    let store = store().await;
    let broken = format!("broken-{}", Uuid::new_v4().simple());
    sqlx::query(
        "insert into cron_schedules (name, queue, kind, cron, next_run_at) values ($1, $2, 'k', 'not a cron', now() - interval '1 hour')",
    )
    .bind(&broken)
    .bind(queue())
    .execute(store.pool())
    .await
    .unwrap();
    let good = schedule("0 2 * * *");
    store.upsert_schedule(good.clone()).await.unwrap();
    make_schedule_due(&store, &good.name).await;

    assert_eq!(
        fire_until_enqueued(&store, &good.queue).await,
        1,
        "the healthy schedule fired"
    );

    store.delete_schedule(&broken).await.unwrap();
    store.delete_schedule(&good.name).await.unwrap();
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

    // eight replicas run their maintenance tick at the same moment.
    let ticks = (0..8).map(|_| {
        let store = Arc::clone(&store);
        tokio::spawn(async move { store.enqueue_due_cron(100).await.unwrap() })
    });
    futures_join(ticks).await;
    // a scheduler from a parallel test may still hold the row; wait for its commit
    assert_eq!(
        fire_until_enqueued(&store, &q).await,
        1,
        "one tick, one job"
    );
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
