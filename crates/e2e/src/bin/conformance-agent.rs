//! The Rust side of the SDK conformance test (`tests/conformance.rs`): a small program
//! built on `conveyor-client` that the test drives. `sdk/typescript/test/conformance.ts`
//! does the same with the TypeScript SDK.

use std::time::Duration;

use conveyor_client::{
    CancellationToken, Client, ClientConfig, ClientError, Job, JobContext, JobError, Worker,
    WorkerConfig, WorkerError,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

#[tokio::main]
async fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("produce") => produce().await,
        Some("work") => work().await,
        other => panic!("unknown command {other:?}"),
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Step {
    Enqueue { job: Spec },
    Batch { jobs: Vec<Spec> },
    Get { id: uuid::Uuid },
}

#[derive(Deserialize)]
struct Spec {
    queue: String,
    kind: String,
    payload: Value,
    key: Option<String>,
    priority: Option<i16>,
}

impl Spec {
    fn job(self) -> Job {
        let mut job = Job::new(self.queue, self.kind, &self.payload).unwrap();
        if let Some(key) = self.key {
            job = job.idempotency_key(key);
        }
        if let Some(priority) = self.priority {
            job = job.priority(priority);
        }
        job
    }
}

/// Runs the steps from `CONVEYOR_STEPS` and prints one result per step.
async fn produce() {
    let config = ClientConfig::new(env("CONVEYOR_URL"), env("CONVEYOR_API_KEY"));
    let client = Client::new(config).unwrap();
    let steps: Vec<Step> = serde_json::from_str(&env("CONVEYOR_STEPS")).unwrap();
    let mut results = Vec::new();
    for step in steps {
        let result = match step {
            Step::Enqueue { job } => client
                .enqueue(job.job())
                .await
                .map(|done| json!({ "id": done.job.id, "duplicate": done.duplicate })),
            Step::Batch { jobs } => client
                .enqueue_batch(jobs.into_iter().map(Spec::job))
                .await
                .map(|items| json!(items)),
            Step::Get { id } => client.job(id).await.map(|job| json!(job)),
        };
        results.push(match result {
            Ok(value) => json!({ "ok": value }),
            Err(ClientError::Api { status, code, .. }) => {
                json!({ "error": { "status": status, "code": code } })
            }
            Err(error) => json!({ "error": { "other": error.to_string() } }),
        });
    }
    println!("{}", Value::from(results));
}

/// Prints when it is dropped before `finish`.
struct Guard(Option<uuid::Uuid>);

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(id) = self.0 {
            println!("cancelled {id}");
        }
    }
}

#[derive(Deserialize)]
struct Typed {
    n: i64,
}

#[derive(Deserialize)]
struct Slow {
    ms: u64,
}

/// Runs a worker until standard input ends. Exits with 3 if the worker stopped for good.
async fn work() {
    let config = WorkerConfig {
        concurrency: 4,
        ..WorkerConfig::new(
            env("CONVEYOR_URL"),
            env("CONVEYOR_API_KEY"),
            env("CONVEYOR_QUEUE"),
            env("CONVEYOR_WORKER_ID"),
        )
    };
    let first = |context: &JobContext| context.attempt == 1;
    let worker = Worker::new(config)
        .on("c.ok", |_: Value, _| async { Ok(()) })
        .on("c.flaky", move |_: Value, context| async move {
            if first(&context) {
                return Err(JobError::retryable("first try"));
            }
            Ok(())
        })
        .on("c.crash", move |_: Value, context| async move {
            assert!(!first(&context), "boom");
            Ok(())
        })
        .on("c.later", move |_: Value, context| async move {
            if first(&context) {
                return Err(JobError::retry_after("busy", Duration::from_secs(2)));
            }
            Ok(())
        })
        .on("c.permanent", |_: Value, _| async {
            Err(JobError::permanent("no such customer"))
        })
        .on("c.typed", |payload: Typed, _| async move {
            if payload.n == 7 {
                Ok(())
            } else {
                Err(JobError::permanent("wrong number"))
            }
        })
        .on("c.slow", |payload: Slow, context| async move {
            println!("started {}", context.job_id);
            tokio::time::sleep(Duration::from_millis(payload.ms)).await;
            Ok(())
        })
        .on("c.hang", |_: Value, context| async move {
            let _guard = Guard(Some(context.job_id));
            println!("started {}", context.job_id);
            std::future::pending::<()>().await;
            Ok(())
        });
    let shutdown = CancellationToken::new();
    let trigger = shutdown.clone();
    tokio::spawn(async move {
        let mut rest = Vec::new();
        tokio::io::stdin().read_to_end(&mut rest).await.unwrap();
        trigger.cancel();
    });
    match worker.run(shutdown).await {
        Ok(()) => println!("drained"),
        Err(WorkerError::Closed { code, .. }) => stop(code),
        Err(WorkerError::Refused { status }) => stop(status),
        Err(error) => panic!("{error}"),
    }
}

fn stop(code: u16) {
    println!("fatal {code}");
    std::process::exit(3);
}
