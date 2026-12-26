//! What a WebSocket session does when it can no longer hold a job's lease.

use std::time::Duration;

use conveyor_e2e::queue;
use conveyor_e2e::sockets::{connect, enqueue, hello, next_of, send, server};

#[tokio::test]
async fn a_job_whose_lease_cannot_be_renewed_is_cancelled_on_the_worker() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-unrenewable", &q, 1)).await;
    next_of(&mut socket, "job").await;

    // a row lock from another session makes every renewal time out, like a slow
    // database; the reaper may hand the job over once the lease has run out
    let mut blocker = server.store.pool().begin().await.unwrap();
    sqlx::query("select 1 from jobs where id = $1 for update")
        .bind(id)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let begun = std::time::Instant::now();
    let cancel = next_of(&mut socket, "cancel").await;
    assert_eq!(cancel["job_id"], id.to_string());
    assert_eq!(cancel["attempt"], 1);
    assert!(
        begun.elapsed() < Duration::from_secs(5),
        "cancelled {:?} after renewals began to fail, with a 3s lease",
        begun.elapsed()
    );
    blocker.rollback().await.unwrap();
}

#[tokio::test]
async fn a_job_taken_away_is_cancelled_on_the_worker() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-taken", &q, 1)).await;
    next_of(&mut socket, "job").await;
    sqlx::query("update jobs set lease_token = gen_random_uuid() where id = $1")
        .bind(id)
        .execute(server.store.pool())
        .await
        .unwrap();
    assert_eq!(
        next_of(&mut socket, "cancel").await["job_id"],
        id.to_string()
    );
}
