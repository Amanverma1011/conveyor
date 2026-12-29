# conveyor

A durable background-job queue written in Rust, using only PostgreSQL for coordination.

You enqueue a job over HTTP ("send this email", "build this report at 2 AM") and a
pool of workers runs it. Jobs are retried with backoff when they fail. If a worker
crashes, its job is taken back and retried; nothing is silently lost. On
Kubernetes, workers autoscale on CPU or, with KEDA, on queue depth.

The only infrastructure is Postgres. There's no Redis, no Kafka and no ZooKeeper, and
no leader election is needed.

```
enqueue ─► Postgres ─► worker claims (SKIP LOCKED) ─► handler runs ─► complete / retry / dead
             ▲   │                │ heartbeat keeps the lease alive
             │   └─ NOTIFY wakes idle workers in ~2 ms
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
| Crashed or stuck workers don't lose jobs | Short leases (10 s, renewed every ~3 s) expire; the reaper retries or buries the job |
| Retries don't stampede a recovering service | Exponential backoff with jitter, capped |
| Enqueue is safe to retry | `Idempotency-Key` → partial unique index; a retry returns the original job, and a key reused for a different request is refused |
| Each cron tick runs once, even with N schedulers | Row lock on the schedule + idempotency key derived from the tick |
| Rolling deploys don't drop work | SIGTERM → stop claiming → drain in-flight jobs → exit; workers claim only kinds they have a handler for, so a new kind waits for a new worker |
| Urgent jobs don't starve the rest | A tenth of each claim goes to the oldest ready jobs, whatever their priority |
| Limits hold over all workers | A claim locks the kind's token bucket, counts what runs, and pays for what it takes in one transaction |
| A pause holds at once | The claim statement reads pauses itself; nothing is cached |
| Dead jobs are kept | Succeeded and cancelled jobs are purged after retention; dead jobs stay for 30 days by default, or forever |
| Workers in any language get the same fencing | WebSocket workers never see a lease token; the server writes through it, so a stale ack is rejected |

Delivery is **at-least-once**: a job can run twice if a worker finishes the work and
then dies before recording it. Handlers should be idempotent, the same contract as
Sidekiq and Celery. [DECISIONS.md](docs/DECISIONS.md#adr-001) explains why
exactly-once is impossible here and what fencing does buy.

## Benchmarks

Measured with `conveyor bench` on a Ryzen 5 7535HS laptop (6 cores, 12 threads,
15 GB, Windows 11), Postgres 18 with default settings on the same machine, release
build, a fresh database per run. Every run also checks that every job succeeded on
its first attempt (no duplicate execution). These runs predate two features
that cost writes: the oldest-first share of each claim
([ADR-020](docs/DECISIONS.md#adr-020)) and the attempt history (ADR-023). Side by side,
each made empty jobs about 15% slower.

| Measurement (two runs) | Result |
|---|---|
| Bulk enqueue (50,000 jobs, `unnest` batch insert) | **31,200–37,600 jobs/s** |
| Drain a backlog, 4 workers × 32 concurrency | **10,400–11,500 jobs/s** |
| Pickup latency at 200 jobs/s (enqueue → start), p50 / p95 / p99 | **1.5–1.6 / 2.4–2.5 / 3.7–4.9 ms** |
| Duplicate executions across all runs | **0** |

This laptop is noisy: the same drain configuration measured anywhere from 2,600
to 11,500 jobs/s across runs on the same day, so these numbers show the order of
magnitude, not a precise figure, and a scaling curve from it would be fiction.
Throughput is bounded by the database's commit rate. Completions that arrive together
share a commit since these runs, which made the drain about 50% faster on a 2-core Linux
machine ([ADR-029](docs/DECISIONS.md)). For real jobs (an HTTP call, a few ms to seconds) the
worker side dominates. [DECISIONS.md](docs/DECISIONS.md#adr-007) covers the next
steps: `synchronous_commit = off` for the jobs table, and
partitioning.

## Quick start

```bash
docker compose up --build          # Postgres + API (migrates on start) + 2 workers

curl -X POST localhost:8080/v1/jobs \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
  -H 'idempotency-key: welcome-user-42' \
  -d '{"queue":"default","kind":"demo.flaky","payload":{"fail_rate":0.5,"ms":100}}'

curl localhost:8080/v1/queues/default/stats -H 'authorization: Bearer dev-token'
```

Without Docker, see [docs/SETUP.md](docs/SETUP.md). For Kubernetes, see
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

## Dashboard

Open http://localhost:8080/ui and log in with `dev-token`. It shows queues, workers, jobs with
every attempt, and schedules, live. Dead jobs can be retried or cancelled there, one by one or
together. More in [USAGE](docs/USAGE.md#dashboard).

## Using it from another service

A service that does not share the database needs only the URL of the API and an
[API key](docs/USAGE.md#api-keys):

| | Enqueue | Run jobs |
|---|---|---|
| Rust: [conveyor-client](crates/client) | yes | over a WebSocket |
| TypeScript: [conveyor-sdk](sdk/typescript) | anywhere with `fetch` | over a WebSocket, on Node and Bun |
| Edge functions: [sample](examples/edge) | with the TypeScript SDK | conveyor [calls them over HTTPS](docs/USAGE.md#http-delivery), signed |
| Anything else | [HTTP API](docs/USAGE.md#http-api) | [WebSocket protocol](docs/USAGE.md#workers-in-other-languages-websocket) |

Both SDKs pass the same test against a real server: `crates/e2e/tests/conformance.rs`.

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|HTTP /v1| API
    subgraph K8s[Kubernetes]
        API[conveyor-api<br/>Axum, HPA on CPU<br/>+ maintenance loop]
        W[conveyor-worker<br/>HPA on CPU, or KEDA<br/>on queue depth]
    end
    API -->|enqueue + NOTIFY| PG[(PostgreSQL)]
    W -->|claim SKIP LOCKED<br/>heartbeat, complete| PG
    PG -.->|LISTEN| W
    KEDA[KEDA, optional] -->|count ready jobs| PG
    KEDA -->|scale| W
```

The code follows ports and adapters (hexagonal), as a Cargo workspace:

| Crate | Responsibility | Depends on |
|---|---|---|
| `conveyor-protocol` | Message types of the HTTP API and the worker WebSocket, input limits. **No IO.** | nothing |
| `conveyor-core` | Job model, validation, retry policy, cron, the `JobStore` trait. **No IO.** | protocol |
| `conveyor-postgres` | `JobStore` on Postgres: SQL, migrations, `LISTEN` | core |
| `conveyor-runtime` | Worker loop, heartbeats, timeouts, graceful drain; maintenance loop | core |
| `conveyor-delivery` | Handler that sends jobs, signed, to HTTPS endpoints | core, runtime |
| `conveyor-api` | Axum router, DTOs, error mapping, auth, WebSocket worker sessions, dashboard | core, protocol |
| `conveyor-client` | Rust SDK: enqueue over HTTP, run jobs over a WebSocket | protocol |
| `conveyor` (cli) | Wires it together: `migrate`, `serve`, `work`, `keys`, `bench` | all |
| `conveyor-e2e` | Integration tests against real Postgres | all |

The runtime and the API don't know Postgres exists. Swapping the store, or adding an
in-memory one for tests, touches one crate.

More detail is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Quality gates

- `clippy::pedantic` with warnings as errors, `unsafe_code = "forbid"`
- 189 tests: 71 unit and doc tests (domain rules, cron evaluation and timezones, the
  WebSocket protocol, which addresses are private), and 118 integration tests against real
  Postgres. They cover
  concurrent claims, lease fencing, crash recovery within seconds, idempotency
  races, cron exactly-once across 8 schedulers, cancellation, limits and pauses across workers, handler panics, timeouts,
  stuck heartbeats and graceful drain, some of them through the HTTP router and real
  WebSocket connections. One suite runs every SDK against a real server.
- CI: fmt, clippy, tests on Postgres 18 and 19, a benchmark smoke run, `cargo-deny`
  (advisories, licenses and sources), kubeconform on the rendered manifests, a
  Docker build, and a deployment to a kind cluster that is checked from the outside: a killed
  worker, a rolling update with an open WebSocket, scaling with KEDA.
- Separate workflows: CodeQL, gitleaks, a review of new dependencies, and Renovate for
  updates.

## Docs

| Doc | What's in it |
|---|---|
| [PRD](docs/PRD.md) | Problem, users, requirements, non-goals |
| [ARCHITECTURE](docs/ARCHITECTURE.md) | Components, job lifecycle, sequence diagrams, schema, Kubernetes topology |
| [DECISIONS](docs/DECISIONS.md) | Each design choice, the alternatives, and the numbers behind it |
| [SETUP](docs/SETUP.md) | Local development and tests |
| [DEPLOY](docs/DEPLOY.md) | Kubernetes, autoscaling, production checklist |
| [USAGE](docs/USAGE.md) | HTTP API, writing handlers, WebSocket protocol, configuration |
| [INTERVIEW](docs/INTERVIEW.md) | How to explain this project, with likely questions and answers |
| [CHANGELOG](CHANGELOG.md) | What changed |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md).
Report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
