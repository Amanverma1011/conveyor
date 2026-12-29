//! One test for every SDK: the same scenarios against a real server, with the SDK in a
//! process of its own. The TypeScript SDK runs on Node and on Bun if they are installed.
//! With `CONVEYOR_REQUIRE_TS=1`, as in CI, a missing one fails the test.

use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use conveyor_client::JobView;
use conveyor_core::{JobState, JobStore, KeyStore, NewApiKey, NewJob, Role};
use conveyor_e2e::agent::{Agent, Sdk};
use conveyor_e2e::sockets::{Server, server, server_on};
use conveyor_e2e::{queue, wait_for_state};
use serde_json::{Value, json};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

/// Whether `node` or `bun` can run the TypeScript agent as it is.
fn runs_typescript(program: &str) -> bool {
    let probe = "const ok: boolean = true; process.exit(ok ? 0 : 1)";
    let file = std::env::temp_dir().join(format!("probe-{}.ts", Uuid::new_v4()));
    std::fs::write(&file, probe).unwrap();
    let ran = Command::new(program).arg(&file).output();
    std::fs::remove_file(&file).unwrap();
    ran.is_ok_and(|out| out.status.success())
}

fn sdks() -> Vec<Sdk> {
    let mut sdks = vec![Sdk {
        name: "rust",
        command: vec![env!("CARGO_BIN_EXE_conformance-agent").into()],
    }];
    let package = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdk/typescript");
    let agent = package.join("test/conformance.ts");
    let local_bun = package.join("node_modules/.bin/bun");
    let bun = if local_bun.exists() {
        local_bun.to_string_lossy().into_owned()
    } else {
        "bun".into()
    };
    for (name, program) in [
        ("typescript on node", "node".into()),
        ("typescript on bun", bun),
    ] {
        if runs_typescript(&program) {
            let command = vec![program, agent.to_string_lossy().into_owned()];
            sdks.push(Sdk { name, command });
        } else {
            let required = std::env::var("CONVEYOR_REQUIRE_TS").is_ok();
            assert!(!required, "{program} cannot run the TypeScript SDK");
            eprintln!("skipped: {name}, because {program} cannot run TypeScript");
        }
    }
    sdks
}

async fn api_key(server: &Server, role: Role, queues: &[&str]) -> (Uuid, String) {
    let secret = conveyor_api::new_secret().unwrap();
    let key = NewApiKey {
        name: "conformance".into(),
        role,
        queues: queues.iter().map(|&q| q.to_owned()).collect(),
        rate_per_sec: None,
    };
    let key = server.store.create_key(key, &secret.hash()).await.unwrap();
    (key.id, secret.as_str().to_owned())
}

async fn enqueue(server: &Server, q: &str, kind: &str, payload: Value) -> Uuid {
    let job = NewJob::new(q, kind, payload);
    server.store.enqueue(job).await.unwrap().into_job().id
}

async fn worker(sdk: &Sdk, server: &Server, q: &str) -> (Uuid, Agent) {
    let (id, key) = api_key(server, Role::Worker, &[q]).await;
    let agent = sdk.work(&server.base(), &key, q, &format!("agent-{q}"));
    (id, agent)
}

#[tokio::test]
async fn producers_enqueue_and_report_errors() {
    let server = server().await;
    for sdk in sdks() {
        let q = queue();
        let (_, key) = api_key(&server, Role::Producer, &[&q]).await;
        let job = |payload: Value| json!({ "queue": q, "kind": "k", "payload": payload });
        let mut keyed = job(json!({ "n": 1 }));
        keyed["key"] = "order-1".into();
        keyed["priority"] = 5.into();
        let mut changed = keyed.clone();
        changed["payload"] = json!({ "n": 2 });
        let elsewhere = json!({ "queue": "other", "kind": "k", "payload": {} });
        let steps = json!([
            { "op": "enqueue", "job": keyed },
            { "op": "enqueue", "job": keyed },
            { "op": "enqueue", "job": changed },
            { "op": "batch", "jobs": [job(json!({})), keyed, job(json!([1]))] },
            { "op": "enqueue", "job": elsewhere },
            { "op": "get", "id": Uuid::nil() },
        ]);
        let results = sdk.produce(&server.base(), &key, &steps).await;
        let name = sdk.name;
        let id = &results[0]["ok"]["id"];
        assert_eq!(results[0]["ok"]["duplicate"], false, "{name}: {results:?}");
        assert_eq!(
            results[1]["ok"],
            json!({ "id": id, "duplicate": true }),
            "{name}"
        );
        assert_eq!(
            results[2]["error"],
            json!({ "status": 409, "code": "conflict" }),
            "{name}"
        );
        let batch = results[3]["ok"].as_array().unwrap();
        let duplicates: Vec<_> = batch.iter().map(|item| &item["duplicate"]).collect();
        assert_eq!(duplicates, [false, true, false], "{name}");
        assert_eq!(&batch[1]["id"], id, "{name}");
        assert_eq!(
            results[4]["error"],
            json!({ "status": 403, "code": "forbidden" }),
            "{name}"
        );
        assert_eq!(
            results[5]["error"],
            json!({ "status": 404, "code": "not_found" }),
            "{name}"
        );
        let stored = server
            .store
            .get(id.as_str().unwrap().parse().unwrap())
            .await
            .unwrap();
        assert_eq!(
            (stored.priority, stored.payload),
            (5, json!({ "n": 1 })),
            "{name}"
        );
    }
}

type Seen = Arc<Mutex<Vec<(String, Value)>>>;

/// An API that is down for the first request and overloaded for the second.
async fn shaky(State(seen): State<Seen>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let auth = headers["authorization"].to_str().unwrap().to_owned();
    let calls = {
        let mut seen = seen.lock().unwrap();
        seen.push((auth, body.clone()));
        seen.len()
    };
    match calls {
        1 => (StatusCode::SERVICE_UNAVAILABLE, "not json").into_response(),
        2 => {
            let error = json!({ "error": { "code": "rate_limited", "message": "slow down" } });
            let wait = [("retry-after", "1")];
            (StatusCode::TOO_MANY_REQUESTS, wait, Json(error)).into_response()
        }
        _ => {
            let now = "2026-01-01T00:00:00Z";
            let job: JobView = serde_json::from_value(json!({
                "id": Uuid::now_v7(), "queue": "q", "kind": "k", "payload": {},
                "state": "available", "priority": 0, "attempt": 0, "max_attempts": 5,
                "run_at": now, "timeout_secs": 300, "created_at": now,
            }))
            .unwrap();
            (StatusCode::CREATED, Json(job)).into_response()
        }
    }
}

#[tokio::test]
async fn producers_retry_without_enqueueing_twice() {
    for sdk in sdks() {
        let seen = Seen::default();
        let app = Router::new()
            .route("/v1/jobs", post(shaky))
            .with_state(Arc::clone(&seen));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let serving = tokio::spawn(async move { axum::serve(listener, app).await });
        // no key in the job: the SDK has to make one up
        let steps =
            json!([{ "op": "enqueue", "job": { "queue": "q", "kind": "k", "payload": {} } }]);
        let begun = std::time::Instant::now();
        let results = sdk.produce(&url, "secret", &steps).await;
        serving.abort();
        assert!(results[0]["ok"].is_object(), "{}: {results:?}", sdk.name);
        assert!(
            begun.elapsed() >= Duration::from_secs(1),
            "{}: ignored Retry-After",
            sdk.name
        );
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3, "{}", sdk.name);
        let key = seen[0].1["idempotency_key"].as_str().unwrap();
        assert_ne!(key, "");
        for (auth, body) in seen.iter() {
            assert_eq!(auth, "Bearer secret");
            assert_eq!(
                body["idempotency_key"], key,
                "{}: a retry changed the key",
                sdk.name
            );
        }
    }
}

#[tokio::test]
async fn workers_report_every_outcome() {
    let server = server().await;
    for sdk in sdks() {
        let q = queue();
        let cases = [
            ("c.ok", json!({}), JobState::Succeeded, 1, ""),
            ("c.typed", json!({ "n": 7 }), JobState::Succeeded, 1, ""),
            (
                "c.typed",
                json!({ "n": "seven" }),
                JobState::Dead,
                1,
                "payload does not match",
            ),
            ("c.flaky", json!({}), JobState::Succeeded, 2, "first try"),
            ("c.crash", json!({}), JobState::Succeeded, 2, ""),
            ("c.later", json!({}), JobState::Succeeded, 2, "busy"),
            (
                "c.permanent",
                json!({}),
                JobState::Dead,
                1,
                "no such customer",
            ),
        ];
        let mut ids = Vec::new();
        for (kind, payload, ..) in &cases {
            ids.push(enqueue(&server, &q, kind, payload.clone()).await);
        }
        let (_, agent) = worker(&sdk, &server, &q).await;
        for (id, (kind, _, state, attempts, error)) in ids.into_iter().zip(&cases) {
            let job = wait_for_state(&server.store, id, *state, WAIT).await;
            assert_eq!(job.attempt, *attempts, "{}: {kind}", sdk.name);
            let history = server.store.attempts(id).await.unwrap();
            let first = history[0].error.clone().unwrap_or_default();
            assert!(first.contains(error), "{}: {kind}: {first}", sdk.name);
            if *kind == "c.later" {
                let waited = history[1].started_at.unwrap() - history[0].finished_at.unwrap();
                assert!(
                    waited >= Duration::from_millis(1_900),
                    "{}: {waited}",
                    sdk.name
                );
            }
        }
        drop(agent);
    }
}

#[tokio::test]
async fn workers_stop_a_cancelled_or_timed_out_job() {
    let server = server().await;
    for sdk in sdks() {
        let q = queue();
        let cancelled = enqueue(&server, &q, "c.hang", json!({})).await;
        let (_, mut agent) = worker(&sdk, &server, &q).await;
        agent.says(&format!("started {cancelled}")).await;
        server.store.cancel(cancelled).await.unwrap();
        agent.says(&format!("cancelled {cancelled}")).await;
        wait_for_state(&server.store, cancelled, JobState::Cancelled, WAIT).await;

        let slow = NewJob::new(&q, "c.hang", json!({}))
            .timeout_secs(1)
            .max_attempts(1);
        let slow = server.store.enqueue(slow).await.unwrap().into_job().id;
        agent.says(&format!("cancelled {slow}")).await;
        let job = wait_for_state(&server.store, slow, JobState::Dead, WAIT).await;
        assert_eq!(job.last_error.as_deref(), Some("timed out after 1s"));
        // the worker is still fine
        let after = enqueue(&server, &q, "c.ok", json!({})).await;
        wait_for_state(&server.store, after, JobState::Succeeded, WAIT).await;
    }
}

#[tokio::test]
async fn workers_drain_when_told_to_stop() {
    let server = server().await;
    for sdk in sdks() {
        let q = queue();
        let slow = enqueue(&server, &q, "c.slow", json!({ "ms": 1_500 })).await;
        let (_, mut agent) = worker(&sdk, &server, &q).await;
        agent.says(&format!("started {slow}")).await;
        agent.stop();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let late = enqueue(&server, &q, "c.ok", json!({})).await;
        agent.says("drained").await;
        assert_eq!(agent.exit_code().await, Some(0), "{}", sdk.name);
        let done = wait_for_state(&server.store, slow, JobState::Succeeded, WAIT).await;
        assert_eq!(done.attempt, 1, "{}: the job was run again", sdk.name);
        let late = server.store.get(late).await.unwrap();
        assert_eq!(
            late.state,
            JobState::Available,
            "{}: took a new job",
            sdk.name
        );
    }
}

#[tokio::test]
async fn workers_reconnect_after_a_server_restart() {
    for sdk in sdks() {
        let first = server().await;
        let q = queue();
        let slow = enqueue(&first, &q, "c.slow", json!({ "ms": 1_000 })).await;
        let (_, mut agent) = worker(&sdk, &first, &q).await;
        agent.says(&format!("started {slow}")).await;
        let port = first.stop().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let second = server_on(port).await;
        let after = enqueue(&second, &q, "c.ok", json!({})).await;
        wait_for_state(&second.store, after, JobState::Succeeded, WAIT).await;
        let slow = wait_for_state(&second.store, slow, JobState::Succeeded, WAIT).await;
        assert_eq!(
            slow.attempt, 1,
            "{}: the restart lost a finished job",
            sdk.name
        );
        drop(agent);
    }
}

#[tokio::test]
async fn workers_give_up_when_reconnecting_cannot_help() {
    let server = server().await;
    for sdk in sdks() {
        let q = queue();
        let wrong = format!("cvk_{}", "0".repeat(64));
        let mut agent = sdk.work(&server.base(), &wrong, &q, "agent-wrong");
        agent.says("fatal 401").await;
        assert_eq!(agent.exit_code().await, Some(3), "{}", sdk.name);

        let (_, producer) = api_key(&server, Role::Producer, &[]).await;
        let mut agent = sdk.work(&server.base(), &producer, &q, "agent-producer");
        agent.says("fatal 403").await;

        let (id, mut agent) = worker(&sdk, &server, &q).await;
        let job = enqueue(&server, &q, "c.ok", json!({})).await;
        wait_for_state(&server.store, job, JobState::Succeeded, WAIT).await;
        server.store.revoke_key(id).await.unwrap();
        agent.says("fatal 4005").await;
        assert_eq!(agent.exit_code().await, Some(3), "{}", sdk.name);
    }
}
