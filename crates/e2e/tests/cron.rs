//! Cron schedules against a real Postgres.

use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{JobStore, ListFilter, NewCronSchedule};
use conveyor_postgres::PgJobStore;
use serde_json::json;
use time::{OffsetDateTime, Weekday};
use uuid::Uuid;

use conveyor_e2e::{LEASE, futures_join, make_schedule_due, queue, store};

fn schedule(cron: &str) -> NewCronSchedule {
    NewCronSchedule::new(
        format!("sched-{}", Uuid::new_v4().simple()),
        queue(),
        "report.build",
        json!({}),
        cron,
    )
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
        !matches!(
            saved.next_run_at.weekday(),
            Weekday::Saturday | Weekday::Sunday
        ),
        "next run {} is on a weekend",
        saved.next_run_at
    );

    let sunday = store.upsert_schedule(schedule("0 9 * * 0")).await.unwrap();
    assert_eq!(sunday.next_run_at.weekday(), Weekday::Sunday);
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

/// Saves a schedule the way releases before migration 0002 did: the day of week as
/// typed, no source expression, and a tick that is already due.
async fn insert_legacy(store: &PgJobStore, cron: &str) -> String {
    let name = format!("legacy-{}", Uuid::new_v4().simple());
    sqlx::query(
        "insert into cron_schedules (name, queue, kind, cron, next_run_at) values ($1, $2, 'k', $3, now() - interval '1 second')",
    )
    .bind(&name)
    .bind(queue())
    .bind(cron)
    .execute(store.pool())
    .await
    .unwrap();
    name
}

async fn stored(store: &PgJobStore, name: &str) -> (String, Option<String>, bool) {
    sqlx::query_as(
        "select cron, cron_source, next_run_at <= now() from cron_schedules where name = $1",
    )
    .bind(name)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn migrating_rewrites_legacy_weekdays_to_standard_numbering() {
    let store = store().await;
    let weekdays = insert_legacy(&store, "0 0 9 * * 1-5").await;
    conveyor_postgres::migrate(store.pool()).await.unwrap();

    let (cron, source, due) = stored(&store, &weekdays).await;
    assert_eq!(cron, "0 0 9 * * 2,3,4,5,6");
    assert_eq!(source.as_deref(), Some("0 0 9 * * 1-5"));
    assert!(!due, "the tick computed for the wrong day must not fire");
    let listed = store.list_schedules().await.unwrap();
    let next = listed
        .iter()
        .find(|s| s.name == weekdays)
        .unwrap()
        .next_run_at;
    assert!(!matches!(
        next.weekday(),
        Weekday::Saturday | Weekday::Sunday
    ));

    // running it again changes nothing
    conveyor_postgres::migrate(store.pool()).await.unwrap();
    assert_eq!(stored(&store, &weekdays).await.0, "0 0 9 * * 2,3,4,5,6");
    store.delete_schedule(&weekdays).await.unwrap();
}

#[tokio::test]
async fn migrating_leaves_an_unreadable_legacy_schedule_alone() {
    let store = store().await;
    let broken = insert_legacy(&store, "not a cron").await;
    let good = insert_legacy(&store, "0 0 9 * * 1").await;
    conveyor_postgres::migrate(store.pool()).await.unwrap();
    assert_eq!(stored(&store, &broken).await.0, "not a cron");
    assert_eq!(stored(&store, &good).await.0, "0 0 9 * * 2");
    store.delete_schedule(&broken).await.unwrap();
    store.delete_schedule(&good).await.unwrap();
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
        changed.next_run_at > OffsetDateTime::now_utc(),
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
        .upsert_schedule(NewCronSchedule::new(
            &name,
            &q,
            "report.build",
            json!({}),
            "0 2 * * *",
        ))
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
        schedule.next_run_at > OffsetDateTime::now_utc(),
        "schedule advanced to its next tick"
    );
    store.delete_schedule(&name).await.unwrap();
}

#[tokio::test]
async fn a_schedule_passes_its_options_to_the_job_and_uses_its_timezone() {
    let store = store().await;
    let new = NewCronSchedule {
        timezone: "Asia/Kolkata".into(),
        priority: 7,
        max_attempts: 2,
        timeout_secs: 60,
        ..schedule("0 9 * * *")
    };
    let saved = store.upsert_schedule(new.clone()).await.unwrap();
    assert_eq!(saved.timezone, "Asia/Kolkata");
    assert_eq!(saved.next_run_at.to_hms(), (3, 30, 0), "09:00 in India");

    // the same time of day in another zone is another tick
    let moved = NewCronSchedule {
        timezone: "UTC".into(),
        ..new.clone()
    };
    let moved = store.upsert_schedule(moved).await.unwrap();
    assert_eq!(moved.next_run_at.to_hms(), (9, 0, 0));

    sqlx::query(
        "update cron_schedules set next_run_at = now() - interval '1 second' where name = $1",
    )
    .bind(&new.name)
    .execute(store.pool())
    .await
    .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let job = loop {
        store.enqueue_due_cron(100).await.unwrap();
        if let Some(job) = store.claim(&new.queue, "w", 1, LEASE).await.unwrap().pop() {
            break job;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the schedule never fired"
        );
    };
    assert_eq!(
        (job.priority, job.max_attempts, job.timeout_secs),
        (7, 2, 60)
    );
    store.delete_schedule(&new.name).await.unwrap();
}
