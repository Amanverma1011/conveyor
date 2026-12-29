# conveyor-client

Rust client for the [conveyor](../../README.md) job queue. A service needs only the URL of the
API and an [API key](../../docs/USAGE.md#api-keys); it never talks to the database.

The crate is not on a registry yet:

```toml
conveyor-client = { git = "https://github.com/Amanverma1011/conveyor" }
```

## Enqueue

```rust
let client = Client::new(ClientConfig::new("https://queue.example.com", api_key))?;
let job = Job::new("default", "email.send", &email)?.idempotency_key("welcome-ada");
let enqueued = client.enqueue(job).await?;
```

- Failed requests are repeated with backoff: no answer, 408, 429 (after `Retry-After`) and 5xx.
- Every job is sent with an idempotency key, so a repeated request creates one job. Without a
  key of yours the client makes one up. It covers that one call; if your program may enqueue the
  same thing twice, set the key yourself.
- `enqueue_batch` sends up to 500 jobs, all or none.

Full program: [examples/producer.rs](examples/producer.rs).

## Run jobs

```rust
Worker::new(WorkerConfig::new("https://queue.example.com", api_key, "default", "pod-1"))
    .on("email.send", |email: Email, job: JobContext| async move {
        send(&email, job.job_id).await.map_err(JobError::retryable)
    })
    .run(shutdown)
    .await?;
```

- The payload is deserialized into the handler's first argument. One that does not fit fails the
  job for good.
- `JobError::retryable` retries with the server's backoff, `JobError::retry_after` waits at least
  as long as you say, and `JobError::permanent` makes the job dead. A panic is retryable.
- A cancelled or timed-out job is dropped at its next `await`.
- When `shutdown` is cancelled, the worker takes no more jobs and finishes the ones in hand for
  up to `drain_grace` (25 s).
- A lost connection is opened again with backoff. The jobs in hand are aborted and retried.
  `run` returns an error only if going on is pointless: the key was refused or revoked, or
  another process uses the same `worker_id`.

Delivery is at least once: a handler must tolerate running twice for the same `job_id`.

Full program: [examples/worker.rs](examples/worker.rs).

A service that shares conveyor's database can use `conveyor-runtime` instead and skip the API.
