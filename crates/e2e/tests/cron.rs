//! Cron schedules against a real Postgres.

mod common;

use chrono::{Datelike, Weekday};
use conveyor_core::{JobStore, NewCronSchedule};
use serde_json::json;
use uuid::Uuid;

use common::{queue, store};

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
