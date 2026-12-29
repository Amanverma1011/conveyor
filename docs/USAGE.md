# Usage

## HTTP API

All `/v1` routes need `Authorization: Bearer <secret>`: an [API key](#api-keys), or the
root token set with `CONVEYOR_API_TOKEN`. Errors always look like:

```json
{ "error": { "code": "invalid_request", "message": "priority must be in -100..=100" } }
```

| Code | Status | Meaning |
|---|---|---|
| `invalid_request` | 400 | Validation failed, unknown field, bad JSON |
| `unauthorized` | 401 | Missing, wrong or revoked secret |
| `forbidden` | 403 | The key's role or queues do not allow this |
| `not_found` | 404 | No such job or schedule |
| `conflict` | 409 | Idempotency key already used for a different request, or transition not allowed (cancel a finished job, retry a job that is not dead) |
| `rate_limited` | 429 | The key sent too many requests; wait for `Retry-After` seconds |
| `unavailable` | 503 | Database unreachable; retry with backoff |

The [dashboard](#dashboard) is at `/ui` on the same port.

### API keys

A key has one role:

| Role | May |
|---|---|
| `producer` | Enqueue (`POST /v1/jobs` and `/v1/jobs/batch`) and read one job and its attempts |
| `worker` | Connect at `/v1/workers/connect` |
| `admin` | Everything |

Each key can be limited to some queues. In another queue, a request that names the queue
gets `403`, and a job id gets `404`. Only a key without queue limits can manage keys, or
list jobs without naming a queue.

Create the first key with the root token, or from a shell that reaches the database:

```bash
conveyor keys create --name shop --role producer --queues emails,receipts
conveyor keys list
conveyor keys revoke <id>
```

| Route | Description |
|---|---|
| `POST /v1/keys` | `{"name","role","queues","rate_per_sec"}`; `queues` (up to 100, default all) and `rate_per_sec` are optional. The reply holds `secret` |
| `GET /v1/keys` | Every key, revoked ones included, with `last_used_at` (accurate to about a minute) |
| `DELETE /v1/keys/{id}` | Revoke for good |

The secret is shown once: only its hash is stored. A revoked key stops working within five
seconds for requests, and its connected workers are closed within about five seconds.

`rate_per_sec` limits the requests of one key on each API replica, with one second's worth
as burst; the default is `--key-rate-per-sec`. A worker connection counts as one request.
The root token has no limit, so keep it for setting things up.

### Enqueue: `POST /v1/jobs`

```json
{
  "queue": "emails",                  // required, [a-z0-9_.-]{1,64}
  "kind": "email.send",               // required, picks the handler
  "payload": { "to": "a@example.com" },  // any JSON, ≤ 256 KiB
  "priority": 0,                      // -100..=100, higher first
  "max_attempts": 5,                  // 1..=100
  "timeout_secs": 300,                // 1..=86400; longest a single attempt may run
  "run_at": "2027-01-01T09:00:00Z",   // or "delay_secs": 60 (not both)
  "idempotency_key": "welcome-42",    // or the Idempotency-Key header
  "group_key": "campaign-7"           // optional tenant, campaign or event, ≤ 128 bytes
}
```

`201 Created` with the job and a `Location` header. If the queue already has a job
with that idempotency key: `200 OK`, the original job, and
`Idempotent-Replayed: true`. If the key was used for a *different* request, `409`:
that is a bug in the caller, and returning the old job would hide it. Unknown fields
are rejected.

### Enqueue many: `POST /v1/jobs/batch`

`{"jobs": [ ... ]}` with 1 to 500 jobs in the shape above, each with its own
`idempotency_key` in the body. All or none are enqueued. The reply lists
`{"id", "duplicate"}` for each job in the same order; an error names the job, as in
`jobs[3]: ...`. The request may be up to 8 MiB.

### Other routes

| Route | Description |
|---|---|
| `GET /v1/jobs/{id}` | One job |
| `GET /v1/jobs/{id}/attempts` | Every attempt, oldest first: `attempt`, `worker`, `started_at`, `finished_at`, `outcome` (`succeeded`, `failed`, `expired`, `cancelled`) and `error`. The last one has no outcome while it runs. Deleted with the job |
| `GET /v1/jobs?queue=&state=&kind=&group_key=&limit=&before=` | Newest first; `kind` and `group_key` need `queue`; pass `next_before` from the response as `before` for the next page. A cursor stays valid after its job is purged |
| `POST /v1/jobs/{id}/cancel` | Cancel a job. `200` if it had not started. `202` if it is running: the worker stops the handler at its next heartbeat (within about 3 s) and the job ends `cancelled`, unless it finishes first. A dead job can be cancelled too, which takes it off the dead list. `409` if it already succeeded or was cancelled |
| `POST /v1/jobs/{id}/retry` | Requeue a dead job with a fresh attempt budget |
| `GET /v1/queues/{queue}/stats` | `ready`, `paused`, `scheduled`, `running`, `succeeded`, `dead`, `cancelled`, `oldest_ready_age_secs` |
| `GET /v1/schedules` | All cron schedules |
| `PUT /v1/schedules/{name}` | Create or replace: `{"queue","kind","payload","cron","enabled","timezone","priority","max_attempts","timeout_secs","jitter_secs"}`; `queue`, `kind` and `cron` are required. `jitter_secs` (0 to 10, default 0) delays each tick by a random time up to that, so that schedules for the same minute do not all start at once. `cron` is 5-field (`*/5 * * * *`) or 6-field with a leading seconds field. `timezone` is an IANA name (default `UTC`). Around daylight saving changes a time of day still fires once a day, and an every-hour schedule keeps its interval. Days of the week use standard numbering: 0-6 with Sunday = 0, 7 also Sunday, or names (`mon-fri`). If both day-of-month and day-of-week are restricted, a time must match both |
| `DELETE /v1/schedules/{name}` | Remove a schedule |
| `POST /v1/schedules/{name}/pause` and `/resume` | Stop or continue a schedule. Ticks missed while it is paused do not fire |
| `POST /v1/schedules/{name}/run` | Enqueue its job now, besides the ticks |
| `GET /v1/workers/connect` | WebSocket for workers in any language (see below) |
| `GET /healthz` | Liveness, no auth, no database |
| `GET /readyz` | Readiness, no auth, pings the database |

`/metrics` (Prometheus) is served on a separate port, `--metrics-bind`, never on the API port.

### Groups

Jobs enqueued with the same `group_key` in one queue can be handled together. Encode the
key in the URL (`tenant 7/a` becomes `tenant%207%2Fa`). Jobs made by a schedule have no
group.

| Route | Description |
|---|---|
| `GET /v1/queues/{queue}/groups/{group}/stats` | Jobs by state |
| `POST /v1/queues/{queue}/groups/{group}/cancel` | Cancels waiting jobs (`changed`) and asks running ones to stop (`requested`) |
| `POST /v1/queues/{queue}/groups/{group}/retry` | Requeues dead jobs with a fresh attempt budget |
| `POST /v1/queues/{queue}/groups/{group}/pause` and `/resume` | See below |

Cancel and retry handle up to 10,000 jobs per call. Repeat while the reply says
`"more": true`.

### Pausing

| Route | Holds back |
|---|---|
| `POST /v1/queues/{queue}/pause` and `/resume` | The whole queue |
| `POST /v1/queues/{queue}/kinds/{kind}/pause` and `/resume` | One kind |
| `POST /v1/queues/{queue}/groups/{group}/pause` and `/resume` | One group |

They answer `204`, also if nothing changed. No restart is needed: a pause holds for every
claim that starts after it. Jobs already running go on, and new jobs can still be
enqueued. A resumed group of more than 5,000 jobs comes back in steps, up to 50,000 a
second for each API replica.

### Limits per kind: `PUT /v1/queues/{queue}/kinds/{kind}/limits`

```json
{
  "rate_per_sec": 20,   // attempts started per second, 0.001..=100000; retries count
  "burst": 5,           // most started at once; default one second's worth, at least 1
  "max_running": 3      // most running at the same time
}
```

At least one of `rate_per_sec` and `max_running` is required. The limits hold over all
workers together, Rust and WebSocket. `DELETE` on the same path removes them. A new limit
reaches jobs of that kind within a second. A job counts as running until its worker ends
it or its lease is taken back, so after a crash a slot is free again only then.

`GET /v1/queues/{queue}/controls` shows everything that is paused or limited.

## Writing handlers

Link `conveyor-runtime` and `conveyor-postgres` into your own binary:

```rust
use conveyor_runtime::{Handlers, JobError};

let handlers = Handlers::new().register("invoice.render", |ctx| async move {
    #[derive(serde::Deserialize)]
    struct Input { invoice_id: i64 }
    let input: Input = ctx.payload()?;                     // mismatch → permanent
    let pdf = render(input.invoice_id).await
        .map_err(JobError::retryable)?;                    // transient → retry
    upload(pdf).await.map_err(JobError::retryable)?;
    Ok(())
});
```

Rules for handlers:

- **Be idempotent.** Delivery is at-least-once. Use the job id as an idempotency key
  with external APIs (most payment APIs accept one), or record
  "done" for `ctx.job.id` in your own table in the same transaction as your write.
- **Choose the error kind.** `retryable` for things that may work later (timeouts,
  5xx, locks); `permanent` for things that never will (validation, 4xx, missing
  record). Permanent errors skip the remaining attempts.
- **Stay within `timeout_secs`.** The handler is aborted at the timeout and the
  attempt counts as a retryable failure.
- `ctx.job.attempt` tells you which attempt this is (1-based).
- A worker claims only the kinds it has a handler for. During a rolling deploy a
  job of a new kind waits, with its attempts intact, until a new worker takes it. If
  no worker ever does, `conveyor_queue_unclaimed` stays above zero.

## Dashboard

Open `/ui` on the API's address and log in with an `admin` key or the root token. A key limited
to queues sees only those. A login lasts 12 hours and ends at once when its key is revoked.
Browsers keep the login only over HTTPS or on `localhost`.

| Page | Shows | Does |
|---|---|---|
| Queues | Depth, lag, jobs done per second, failures, workers, pauses, ready jobs without a worker | |
| One queue | The same in detail, limits, connected workers | Pause and resume the queue, a kind or a group |
| Jobs | Search by queue, state, kind and group | Retry or cancel dead jobs, ticked or all that match, up to 10,000 at a time after a confirmation |
| One job | Payload, last error, every attempt | Retry, cancel |
| Schedules | When each runs and ran | Pause, resume, run now |

Open pages stay current: changes arrive over a WebSocket, at most once a second. To list dead
jobs for a bulk action, choose a queue and the state `dead`. Rates and the chart start when
someone opens the dashboard; nothing is recorded while nobody looks. At most 200 queues are
shown.

## Workers in other languages (WebSocket)

For Rust and TypeScript use the SDKs: [conveyor-client](../crates/client) and
[conveyor-sdk](../sdk/typescript). This is the protocol they speak.

Connect to `GET /v1/workers/connect` with a `worker` key. All
frames are JSON text with a `type`. The server keeps the lease tokens; you refer to
a job by `job_id` and `attempt`.

| Direction | Frame | Notes |
|---|---|---|
| → | `{"type":"hello","protocol":1,"worker_id","queue","kinds":[...],"credits"}` | First frame, within 2 s. `credits` = most unacked jobs (1..=256) |
| ← | `{"type":"hello","protocol":1,"session_id","ping_interval_ms","silence_timeout_ms","credits"}` | Handshake accepted |
| ← | `{"type":"job","job_id","attempt","max_attempts","kind","payload","timeout_secs"}` | Only kinds you listed |
| → | `{"type":"ack","job_id","attempt","outcome":"ok"\|"retryable"\|"permanent","message","retry_after_secs"}` | Frees one credit. `message` and `retry_after_secs` are optional; the latter is the shortest wait before a retry, at most 24 h |
| ← | `{"type":"cancel","job_id","attempt"}` | The server gave this attempt up (cancelled by an operator, lease lost or not renewed in time, or timed out): stop the work, an ack is ignored |
| → | `{"type":"ping","t"}` | Every `ping_interval_ms` (1 s). `t` is your own clock. Silence over `silence_timeout_ms` (2.5 s) closes the socket |
| ← | `{"type":"pong","t"}` | Your `t`, to measure the round trip |
| ← | `{"type":"drain"}` | Server shutting down: finish and ack what you hold |
| → | `{"type":"drain"}` | You are shutting down: no more jobs come, and the server closes with 1000 after your last ack |

Close codes: 1000 drained at your request, 4000 heartbeat timeout, 4001 replaced by a newer connection with the
same `worker_id`, 4002 no `hello` in time, 4003 second `hello`, 4004 not reading
fast enough, 4005 API key revoked, 1008 invalid frame or a queue the key may not use, 1001
server going away. On any disconnect the jobs
you held are retried. Reconnect with backoff. An ack for an attempt you no longer
hold (timed out, or reassigned) is ignored.

## HTTP delivery

For code that cannot hold a connection open, such as an edge function, a worker can send jobs
to an HTTPS endpoint. Each endpoint handles one job kind. They are listed in a JSON file for
`conveyor work`:

```json
[{ "kind": "welcome.send", "url": "https://jobs.example.com/run", "secret": "at least 32 characters" }]
```

```bash
conveyor work --queue default --endpoints-file /etc/conveyor/endpoints.json
```

The file holds secrets, so mount it from a secret store. A producer enqueues the kind as usual
and does not know how it is run; limits, pauses and metrics per kind work as for any other.

Each attempt is one `POST`:

```json
{ "job_id": "...", "kind": "welcome.send", "attempt": 1, "max_attempts": 5, "payload": {} }
```

| Header | Value |
|---|---|
| `conveyor-timestamp` | Seconds since 1970 when the request was signed |
| `conveyor-signature` | `v1=` and the hex HMAC-SHA256 of `{timestamp}.{body}` with the endpoint's secret |

The receiver must check both, and refuse old timestamps; `verifyDelivery` of the
[TypeScript SDK](../sdk/typescript) does. `job_id` is the same for every attempt.

| Answer | Then |
|---|---|
| 2xx | The job succeeded |
| 429, 5xx, no answer | Retried with backoff, no sooner than `Retry-After` (seconds or a date, at most 24 h) |
| Anything else | The job is dead. Redirects are not followed |

`timeout_secs` of the job bounds each request. Only HTTPS and public addresses are allowed. The
check runs on the address that a name resolves to when the request is made.
`--dev-insecure-endpoints` lifts both rules for local development. A full example is
[`examples/edge`](../examples/edge).

### Enqueue in the same transaction as your write

From Rust, `enqueue_in` applies the same validation and idempotency rules as the API:

```rust
let mut tx = pool.begin().await?;
save_order(&mut tx, &order).await?;
conveyor_postgres::enqueue_in(&mut tx, &NewJob::new("emails", "receipt.send", payload)).await?;
tx.commit().await?;
```

This works only for a service that shares conveyor's database. With a database of your
own, call the HTTP API with an idempotency key and retry until you get an answer.
From any other language that shares the database, plain SQL works too.

The point of a Postgres-backed queue: the job exists if and only if the order does.

```sql
BEGIN;
INSERT INTO orders (...) VALUES (...);
INSERT INTO jobs (id, queue, kind, payload)
  VALUES (gen_random_uuid(), 'emails', 'receipt.send', '{"order_id": 123}');
SELECT pg_notify('conveyor_jobs', 'emails');
COMMIT;
```

## Commands

| Command | What it does |
|---|---|
| `conveyor migrate` | Apply pending migrations and exit |
| `conveyor serve` | HTTP API, WebSocket workers and the maintenance loop (reaper, cron, purge, gauges) |
| `conveyor keys` | Create, list and revoke [API keys](#api-keys) |
| `conveyor work` | Run a worker with the built-in demo handlers |
| `conveyor bench` | Measure throughput and pickup latency; fails on any duplicate execution. `conveyor bench --help` lists its flags |

## Configuration

| Flag | Env | Default | Applies to |
|---|---|---|---|
| `--database-url` | `DATABASE_URL` | required | all |
| `--db-max-connections` | `CONVEYOR_DB_MAX_CONNECTIONS` | 20 | all |
| `--log-format` | `CONVEYOR_LOG_FORMAT` | text (`json` in k8s) | all |
| | `RUST_LOG` | `info,sqlx=warn` | all |
| `--bind` | `CONVEYOR_BIND` | `0.0.0.0:8080` | serve |
| `--api-token` | `CONVEYOR_API_TOKEN` | none | serve; root token. Without it, `serve` needs an admin key in the database to start |
| `--dev-no-auth` | `CONVEYOR_DEV_NO_AUTH` | false | serve; no authentication at all, for local development only |
| `--key-rate-per-sec` | `CONVEYOR_KEY_RATE_PER_SEC` | 200 | serve; requests per second of a key without its own rate |
| `--socket-handshake-ms` | `CONVEYOR_SOCKET_HANDSHAKE_MS` | 2000 | serve; time for a worker's `hello` |
| `--socket-ping-ms` | `CONVEYOR_SOCKET_PING_MS` | 1000 | serve; how often workers send `ping` |
| `--socket-silence-ms` | `CONVEYOR_SOCKET_SILENCE_MS` | 2500 | serve; silence that closes a worker's connection |
| `--socket-sweep-ms` | `CONVEYOR_SOCKET_SWEEP_MS` | 500 | serve; how often silence and job timeouts are checked |
| `--socket-lease-secs` | `CONVEYOR_SOCKET_LEASE_SECS` | 10 | serve; lease of a job a socket worker holds |
| `--observe-queues` | `CONVEYOR_OBSERVE_QUEUES` | `default` | serve |
| `--retention-hours` | `CONVEYOR_RETENTION_HOURS` | 168 | serve; succeeded and cancelled jobs |
| `--dead-retention-hours` | `CONVEYOR_DEAD_RETENTION_HOURS` | 720 | serve; dead jobs, 0 keeps them forever |
| `--migrate` | `CONVEYOR_MIGRATE_ON_START` | false | serve |
| `--queue` | `CONVEYOR_QUEUE` | `default` | work |
| `--concurrency` | `CONVEYOR_CONCURRENCY` | 16 | work |
| `--claim-batch` | `CONVEYOR_CLAIM_BATCH` | 16 | work |
| `--oldest-percent` | `CONVEYOR_OLDEST_PERCENT` | 10 | work; share of claims taken oldest first whatever the priority, 0 for strict priority |
| `--lease-secs` | `CONVEYOR_LEASE_SECS` | 10 | work; delay before a crashed worker's jobs are retried |
| `--endpoints-file` | `CONVEYOR_ENDPOINTS_FILE` | none | work; [HTTPS endpoints](#http-delivery) to deliver jobs to |
| `--dev-insecure-endpoints` | `CONVEYOR_DEV_INSECURE_ENDPOINTS` | false | work; allow plain HTTP and private addresses, for local development only |
| `--worker-id` | `CONVEYOR_WORKER_ID` | `$HOSTNAME-pid` | work |
| `--metrics-bind` | `CONVEYOR_METRICS_BIND` | `0.0.0.0:9090` | serve, work |
| `--shutdown-grace-secs` | `CONVEYOR_SHUTDOWN_GRACE_SECS` | 25 | work |
