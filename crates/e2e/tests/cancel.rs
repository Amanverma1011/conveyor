//! Cancelling jobs that are already running.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use conveyor_core::{FailureOutcome, Heartbeat, JobState, JobStore, NewJob};
use conveyor_e2e::http::{app, call};
use conveyor_e2e::sockets::{connect, enqueue, hello, next_of, send, server};
use conveyor_e2e::{LEASE, config, fast_retry, private_store, queue, start, store, wait_for_state};
use conveyor_runtime::{CancellationToken, Handlers, WorkerConfig};
use serde_json::json;

const SOON: Duration = Duration::from_secs(10);

#[tokio::test]
async fn cancelling_a_running_job_stops_its_handler() {
    struct SetOnDrop(Arc<AtomicBool>);
    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let store = Arc::new(store().await);
    let q = queue();
    let stopped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stopped);
    let handlers = Handlers::new().register("k", move |_| {
        let guard = SetOnDrop(Arc::clone(&flag));
        async move {
            tokio::time::sleep(Duration::from_secs(600)).await;
            drop(guard);
            Ok(())
        }
    });
    let shutdown = CancellationToken::new();
    let config = WorkerConfig {
        lease: Duration::from_secs(1),
        ..config(&q, "w")
    };
    let worker = start(&store, handlers, config, &shutdown);
    let id = enqueue(&store, &q).await;
    wait_for_state(&store, id, JobState::Running, SOON).await;

    let asked = store.cancel(id).await.unwrap();
    assert_eq!(asked.state, JobState::Running);
    assert!(asked.cancel_requested_at.is_some());
    let done = wait_for_state(&store, id, JobState::Cancelled, SOON).await;
    assert!(done.finished_at.is_some());
    assert!(stopped.load(Ordering::SeqCst), "the handler kept running");
    shutdown.cancel();
    worker.await.unwrap();
}

#[tokio::test]
async fn a_failure_or_expiry_after_the_request_ends_the_job() {
    let store = private_store().await;
    let q = queue();
    for expire in [false, true] {
        store
            .enqueue(NewJob::new(&q, "k", json!({})))
            .await
            .unwrap();
        let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
        let lease = job.lease().unwrap();
        assert_eq!(
            store.heartbeat(lease, LEASE).await.unwrap(),
            Heartbeat::Renewed
        );
        store.cancel(job.id).await.unwrap();
        // asking twice changes nothing
        store.cancel(job.id).await.unwrap();
        assert_eq!(
            store.heartbeat(lease, LEASE).await.unwrap(),
            Heartbeat::CancelRequested
        );
        if expire {
            sqlx::query(
                "update jobs set lease_expires_at = now() - interval '1 second' where id = $1",
            )
            .bind(job.id)
            .execute(store.pool())
            .await
            .unwrap();
            store.reap_expired(&fast_retry(), 500).await.unwrap();
        } else {
            store
                .fail(lease, "x", FailureOutcome::RetryAfter(Duration::ZERO))
                .await
                .unwrap();
        }
        wait_for_state(&store, job.id, JobState::Cancelled, SOON).await;
    }
}

#[tokio::test]
async fn a_socket_worker_is_told_to_stop() {
    let server = server().await;
    let q = queue();
    let id = enqueue(&server.store, &q).await;
    let mut socket = connect(&server).await;
    send(&mut socket, hello("ts-cancel", &q, 1)).await;
    next_of(&mut socket, "job").await;
    server.store.cancel(id).await.unwrap();
    assert_eq!(
        next_of(&mut socket, "cancel").await["job_id"],
        id.to_string()
    );
    wait_for_state(&server.store, id, JobState::Cancelled, SOON).await;
}

#[tokio::test]
async fn http_cancel_answers_202_while_the_job_runs() {
    let (app, store) = app().await;
    let q = queue();
    let id = enqueue(&store, &q).await;
    store.claim(&q, "w", 1, LEASE).await.unwrap();
    let uri = format!("/v1/jobs/{id}/cancel");
    let reply = call(&app, "POST", &uri, None, &[]).await;
    assert_eq!(reply.status, StatusCode::ACCEPTED);
    assert_eq!(reply.body["state"], "running");
    assert!(reply.body["cancel_requested_at"].is_string());
}
