# conveyor

A durable background-job queue written in Rust, using only PostgreSQL for coordination.

You enqueue a job over HTTP ("send this email", "build this report at 2 AM") and a
pool of workers runs it. Jobs are retried with backoff when they fail. If a worker
crashes, its job is taken back and retried; nothing is silently lost. Workers
autoscale on Kubernetes with queue depth.

The only infrastructure is Postgres. There's no Redis, no Kafka and no ZooKeeper, and
no leader election is needed.

```
enqueue ─► Postgres ─► worker claims (SKIP LOCKED) ─► handler runs ─► complete / retry / dead
             ▲   │                │ heartbeat keeps the lease alive
             │   └─ NOTIFY wakes idle workers in ~1 ms
             └──── reaper takes back jobs from crashed workers (lease expired)
```

## Why this exists

Every product backend needs one: sending emails, charging cards, generating
invoices, syncing to third parties. The usual answer is Sidekiq + Redis, or Celery
+ RabbitMQ, which means one more stateful system to run, back up and keep consistent
with the main database. If the job lives in the same Postgres as your data, you can
enqueue it **in the same transaction** as the business write. Either both happen or
neither does, so there is no dual-write bug.

conveyor shows how to get the hard properties right on plain Postgres, and measures
them.

## Guarantees

| Property | How |
|---|---|
| No job is claimed by two workers at once | `SELECT … FOR UPDATE SKIP LOCKED` in the claim query |
| A worker that lost its job cannot overwrite the result | Every write is conditional on a per-attempt **lease token** (fencing) |
| Crashed or stuck workers don't lose jobs | Leases expire; the reaper retries or buries the job |
| Retries don't stampede a recovering service | Exponential backoff with jitter, capped |
| Enqueue is safe to retry | `Idempotency-Key` → partial unique index; a retry returns the original job |
| Each cron tick runs once, even with N schedulers | Row lock on the schedule + idempotency key derived from the tick |
| Rolling deploys don't drop work | SIGTERM → stop claiming → drain in-flight jobs → exit |

Delivery is **at-least-once**: a job can run twice if a worker finishes the work and
then dies before recording it. Handlers should be idempotent, the same contract as
SQS, Sidekiq and Celery. [DECISIONS.md](docs/DECISIONS.md#adr-001) explains why
exactly-once is impossible here and what fencing does buy.

## Benchmarks

Measured with `conveyor bench` on a 12-core Windows 11 laptop, Postgres 18 with
default settings on the same machine, release build. Every run also checks that
every job succeeded on its first attempt (no duplicate execution).

| Measurement | Result |
|---|---|
| Bulk enqueue (50,000 jobs, `unnest` batch insert) | **65,900 jobs/s** |
| Drain a backlog, 4 workers × 32 concurrency | **12,700 jobs/s** |
| Pickup latency at 200 jobs/s (enqueue → start), p50 / p95 / p99 | **0.9 / 1.4 / 2.1 ms** |
| Duplicate executions across all runs | **0** |

Horizontal scaling, 30,000 no-op jobs (several runs, laptop disk, so expect noise):

| Workers | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| Drain jobs/s | 5,400 | 8,000 | 8,300–12,700 | 9,000–11,600 |

Throughput levels off at 4–8 workers because each completion is its own committed
`UPDATE`, so the database's commit rate becomes the limit. For real jobs (an HTTP
call, a few ms to seconds) the worker side dominates and adding workers scales
almost linearly. [DECISIONS.md](docs/DECISIONS.md#adr-007) covers the next steps:
batched acks, `synchronous_commit = off` for the jobs table, and partitioning.

## Quick start

```bash
docker compose up --build          # Postgres + API (migrates on start) + 2 workers

curl -X POST localhost:8080/v1/jobs \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
  -H 'idempotency-key: welcome-user-42' \
  -d '{"queue":"default","kind":"demo.flaky","payload":{"fail_rate":0.5,"ms":100}}'

curl localhost:8080/v1/queues/default/stats -H 'authorization: Bearer dev-token'
```

Without Docker, see [docs/SETUP.md](docs/SETUP.md). For Kubernetes (kind + KEDA), see
[docs/DEPLOY.md](docs/DEPLOY.md).

## Using it as a library

```rust
let handlers = Handlers::new()
    .register("email.send", |ctx| async move {
        let email: Email = ctx.payload()?;              // bad payload → permanent error
        mailer.send(&email).await
            .map_err(|e| JobError::retryable(e))?;      // 5xx → retry with backoff
        Ok(())
    });

let worker = Worker::new(store, handlers, WorkerConfig::new("emails", pod_name))?;
spawn_wakeup_listener(pool, "emails".into(), worker.wake_handle());
worker.run(shutdown_token).await;                        // drains on SIGTERM
```

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|HTTP /v1| API
    subgraph K8s[Kubernetes]
        API[conveyor-api<br/>Axum, HPA on CPU<br/>+ maintenance loop]
        W[conveyor-worker<br/>KEDA on queue depth]
    end
    API -->|enqueue + NOTIFY| PG[(PostgreSQL)]
    W -->|claim SKIP LOCKED<br/>heartbeat, complete| PG
    PG -.->|LISTEN| W
    KEDA[KEDA] -->|count ready jobs| PG
    KEDA -->|scale| W
```

The code follows ports and adapters (hexagonal), as a Cargo workspace:

| Crate | Responsibility | Depends on |
|---|---|---|
| `conveyor-core` | Job model, validation, retry policy, cron, the `JobStore` trait. **No IO.** | nothing |
| `conveyor-postgres` | `JobStore` on Postgres: SQL, migrations, `LISTEN` | core |
| `conveyor-runtime` | Worker loop, heartbeats, timeouts, graceful drain; maintenance loop | core |
| `conveyor-api` | Axum router, DTOs, error mapping, auth | core |
| `conveyor` (cli) | Wires it together: `migrate`, `serve`, `work`, `bench` | all |
| `conveyor-e2e` | Integration tests against real Postgres | all |

The runtime and the API don't know Postgres exists. Swapping the store, or adding an
in-memory one for tests, touches one crate.

More detail is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Quality gates

- `clippy::pedantic` with warnings as errors, `unsafe_code = "forbid"`
- 45 tests: 20 unit and doc tests of pure domain rules, and 25 integration tests
  against real Postgres. The integration tests cover concurrent claims, lease
  fencing, idempotency races, cron exactly-once across 8 schedulers, handler panics,
  timeouts and graceful drain; 6 of them go through the real HTTP router.
- CI: fmt, clippy, tests on Postgres 18, a benchmark smoke run, `cargo-deny`
  (advisories and licenses), gitleaks, CodeQL, kubeconform on the rendered
  manifests, and a Docker build.

## Docs

| Doc | What's in it |
|---|---|
| [PRD](docs/PRD.md) | Problem, users, requirements, non-goals |
| [ARCHITECTURE](docs/ARCHITECTURE.md) | Components, job lifecycle, sequence diagrams, schema, Kubernetes topology |
| [DECISIONS](docs/DECISIONS.md) | Each design choice, the alternatives, and the numbers behind it |
| [SETUP](docs/SETUP.md) | Local development and tests |
| [DEPLOY](docs/DEPLOY.md) | Kubernetes, KEDA, production checklist |
| [USAGE](docs/USAGE.md) | HTTP API reference and configuration |
| [INTERVIEW](docs/INTERVIEW.md) | How to explain this project, with likely questions and answers |

## License

MIT
