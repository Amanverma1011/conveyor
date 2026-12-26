//! WebSocket workers end to end: a real server on a loopback port, a real
//! WebSocket client, a real Postgres.

use std::time::Duration;

use conveyor_api::ws::protocol::close;
use conveyor_core::{JobState, JobStore};
use conveyor_e2e::sockets::{close_code, connect, enqueue, hello, next_of, send, server};
use conveyor_e2e::{queue, wait_for_state};
use serde_json::json;

#[tokio::test]
async fn a_socket_worker_runs_a_job_to_success() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-1", &q, 4)).await;
    let welcome = next_of(&mut socket, "hello").await;
    assert_eq!(welcome["credits"], 4);

    let job = next_of(&mut socket, "job").await;
    assert_eq!(job["job_id"], id.to_string());
    assert!(
        job.get("lease_token").is_none(),
        "the lease token stays on the server"
    );
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "ok" }),
    )
    .await;
    wait_for_state(
        &server.store,
        id,
        JobState::Succeeded,
        Duration::from_secs(5),
    )
    .await;
}

#[tokio::test]
async fn a_killed_socket_workers_job_goes_to_another_worker() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut first = connect(&server).await;
    send(&mut first, hello("ts-a", &q, 1)).await;
    next_of(&mut first, "job").await;
    drop(first); // the worker process dies mid-job

    let mut second = connect(&server).await;
    send(&mut second, hello("ts-b", &q, 1)).await;
    let job = next_of(&mut second, "job").await;
    assert_eq!(job["job_id"], id.to_string());
    assert_eq!(job["attempt"], 2);
    send(
        &mut second,
        json!({ "type": "ack", "job_id": id, "attempt": 2, "outcome": "ok" }),
    )
    .await;
    wait_for_state(
        &server.store,
        id,
        JobState::Succeeded,
        Duration::from_secs(5),
    )
    .await;
}

#[tokio::test]
async fn a_stale_ack_after_reassignment_is_rejected() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-stale", &q, 1)).await;
    next_of(&mut socket, "job").await;

    // the job is taken back behind this worker's back, as if its lease had expired
    sqlx::query(
        "update jobs set state = 'available', lease_token = null, lease_expires_at = null where id = $1",
    )
    .bind(id)
    .execute(server.store.pool())
    .await
    .unwrap();
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "ok" }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let job = server.store.get(id).await.unwrap();
    assert_ne!(
        job.state,
        JobState::Succeeded,
        "a stale ack completed the job"
    );
}

#[tokio::test]
async fn the_server_enforces_handshake_heartbeat_and_identity() {
    let server = server().await;
    let q = queue();

    let mut silent = connect(&server).await;
    assert_eq!(close_code(&mut silent).await, close::HANDSHAKE_TIMEOUT);

    let mut no_pongs = connect(&server).await;
    send(&mut no_pongs, hello("ts-quiet", &q, 1)).await;
    assert_eq!(close_code(&mut no_pongs).await, close::HEARTBEAT_TIMEOUT);

    let mut twice = connect(&server).await;
    send(&mut twice, hello("ts-twice", &q, 1)).await;
    send(&mut twice, hello("ts-twice", &q, 1)).await;
    assert_eq!(close_code(&mut twice).await, close::DUPLICATE_HANDSHAKE);

    let mut old = connect(&server).await;
    send(&mut old, hello("ts-same", &q, 1)).await;
    next_of(&mut old, "hello").await;
    let mut new = connect(&server).await;
    send(&mut new, hello("ts-same", &q, 1)).await;
    assert_eq!(close_code(&mut old).await, close::REPLACED);

    let mut greedy = connect(&server).await;
    send(&mut greedy, hello("ts-greedy", &q, 100_000)).await;
    assert_eq!(close_code(&mut greedy).await, close::INVALID);
}

#[tokio::test]
async fn shutdown_drains_before_closing() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-drain", &q, 1)).await;
    next_of(&mut socket, "job").await;

    server.shutdown.cancel();
    next_of(&mut socket, "drain").await;
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "ok" }),
    )
    .await;
    assert_eq!(close_code(&mut socket).await, close::GOING_AWAY);
    wait_for_state(
        &server.store,
        id,
        JobState::Succeeded,
        Duration::from_secs(5),
    )
    .await;
}

#[tokio::test]
async fn a_permanent_failure_is_recorded_with_its_message() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-fail", &q, 1)).await;
    next_of(&mut socket, "job").await;
    send(
        &mut socket,
        json!({ "type": "ack", "job_id": id, "attempt": 1, "outcome": "permanent", "message": "bad address" }),
    )
    .await;
    let job = wait_for_state(&server.store, id, JobState::Dead, Duration::from_secs(5)).await;
    assert_eq!(job.last_error.as_deref(), Some("bad address"));
}
