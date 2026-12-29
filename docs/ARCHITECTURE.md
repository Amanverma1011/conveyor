# Architecture

## Components

```mermaid
flowchart TB
    subgraph Clients
        APP[Application services]
        OPS[On-call / admin]
    end

    subgraph API["conveyor-api pods (2–6, HPA on CPU)"]
        R[Axum router<br/>auth, limits, request ids]
        WS[Worker sockets<br/>claim · renew · ack for remote workers]
        M[Maintenance loop<br/>reaper · cron · purge · gauges]
    end

    subgraph WRK["conveyor-worker pods (autoscaled)"]
        CL[Claim loop]
        H1[Handler task]
        H2[Handler task]
        HB[Heartbeats]
    end

    PG[(PostgreSQL<br/>jobs · job_attempts · schedules<br/>worker_sessions · pauses · limits)]
    PROM[Prometheus]
    KEDA[KEDA, optional]

    TSW[Workers in other languages] <-->|WebSocket /v1/workers/connect| WS
    WS --> PG
    APP -->|POST /v1/jobs| R
    OPS -->|stats, cancel, retry, schedules| R
    R --> PG
    M --> PG
    CL -->|claim| PG
    PG -.->|NOTIFY conveyor_jobs| CL
    CL --> H1 & H2
    HB -->|extend lease| PG
    H1 & H2 -->|complete / fail| PG
    KEDA -->|SELECT count ready| PG
    KEDA -->|scale replicas| WRK
    PROM -->|/metrics| API & WRK
```

Everything except Postgres is stateless. Any API pod can serve any request; any
worker pod can run any job of its queue; losing any pod loses no data.

## Code structure (ports and adapters)

```mermaid
flowchart LR
    CORE["conveyor-core<br/>Job, NewJob, RetryPolicy,<br/>CronSchedule, JobStore trait"]
    PGA["conveyor-postgres<br/>PgJobStore (SQL)"]
    RT["conveyor-runtime<br/>Worker, maintenance"]
    API["conveyor-api<br/>Axum router"]
    CLI["conveyor (bin)<br/>config, wiring, bench"]
    PGA --> CORE
    RT --> CORE
    API --> CORE
    CLI --> PGA & RT & API
```

Rules the layout enforces:

- `core` has no IO and no async runtime. Validation, the retry decision and cron
  math are pure functions with unit tests.
- `runtime` and `api` are generic over `S: JobStore` and never import `sqlx`.
- SQL lives only in `conveyor-postgres`. Row structs (`JobRow`) are converted to
  domain types at the boundary, so a schema change never leaks into the domain.
- The API has its own DTOs (`JobView`), so internal fields such as the lease token
  cannot be serialized by accident.

## Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> available: enqueue
    available --> running: claim (attempt += 1, new lease token)
    available --> cancelled: cancel
    running --> cancelled: cancel requested, worker stops
    running --> succeeded: complete (token matches)
    running --> available: fail retryable / lease expired<br/>run_at = now() + backoff
    running --> dead: fail permanent / attempts exhausted
    dead --> available: requeue (attempt = 0)
    succeeded --> [*]: purged after retention
    dead --> [*]: purged after dead retention (30 days)
    cancelled --> [*]: purged after retention
```

A job scheduled for later is `available` with `run_at` in the future. There is no
separate `scheduled` state, so "is this claimable" is one predicate
(`state = 'available' and run_at <= now()`) served by one partial index.

## Key flows

### Enqueue (idempotent)

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as Postgres
    C->>A: POST /v1/jobs (Idempotency-Key: k)
    A->>A: validate (core::NewJob::validate)
    A->>P: BEGIN; INSERT … ON CONFLICT (queue, idempotency_key) DO NOTHING RETURNING *
    alt inserted
        A->>P: pg_notify('conveyor_jobs', queue); COMMIT
        A-->>C: 201 Created + Location
    else key exists, same request fingerprint
        A->>P: SELECT the existing job; COMMIT
        A-->>C: 200 OK + Idempotent-Replayed: true (same job)
    else key exists, different request
        A-->>C: 409 conflict
    end
```

When two requests with the same key race, the second `INSERT` waits on the unique
index for the first transaction, then does nothing; its follow-up `SELECT` sees the
committed winner. The test `concurrent_enqueues_with_one_idempotency_key_create_one_job`
fires 20 at once and checks that exactly one is created.

### Claim, heartbeat, complete

```mermaid
sequenceDiagram
    participant W as Worker claim loop
    participant T as Handler task
    participant P as Postgres
    W->>P: WITH next AS (SELECT id … ORDER BY priority DESC, run_at, id<br/>LIMIT free_slots FOR UPDATE SKIP LOCKED)<br/>UPDATE … SET state='running', lease_token=gen_random_uuid(),<br/>lease_expires_at=now()+lease RETURNING *
    P-->>W: jobs (each with its lease token)
    W->>T: spawn handler(job)
    loop every lease/3 (lease defaults to 10 s)
        T->>P: UPDATE … SET lease_expires_at = now()+lease<br/>WHERE id=$1 AND lease_token=$2 AND state='running'
    end
    T->>P: UPDATE … SET state='succeeded'<br/>WHERE id=$1 AND lease_token=$2 AND state='running'
    Note over T,P: 0 rows updated → LeaseLost: another worker owns the job; drop the result
```

- **Oldest first share.** The diagram shows the claim by priority. By default a tenth of
  each claim is taken by `run_at` alone in the same statement, so low priorities still
  run (ADR-020).
- **Backpressure.** The loop claims at most `concurrency - in_flight` jobs, so a
  worker never holds more leases than it can run.
- **Wakeups.** An idle worker waits on NOTIFY or a 1 s poll, whichever comes first.
  NOTIFY is transactional (sent only on commit), so a worker is never woken for a
  rolled-back job. Measured pickup p99 is 3.7–4.9 ms (README).
- **Isolation.** Each handler runs in its own Tokio task: a panic becomes a
  retryable failure instead of killing the worker, and a timeout aborts the task.

### Crash recovery and fencing

```mermaid
sequenceDiagram
    participant A as Worker A
    participant P as Postgres
    participant R as Reaper (any API pod)
    participant B as Worker B
    A->>P: claim → token tA
    Note over A: process paused (GC, network partition, node freeze)
    R->>P: SELECT … WHERE state='running' AND lease_expires_at < now()<br/>FOR UPDATE SKIP LOCKED
    R->>P: UPDATE … state='available', lease_token=NULL, run_at=now()+backoff
    B->>P: claim → token tB (attempt 2)
    A->>P: complete(tA) → 0 rows → LeaseLost, result discarded
    B->>P: complete(tB) → succeeded
```

The lease token is a fencing token. Without it, worker A waking up late would mark
the job succeeded (or failed) while B is still running it. The test
`expired_lease_is_reaped_and_the_stale_worker_is_fenced` plays exactly this script.

### Cron

Every API pod's maintenance loop runs `enqueue_due_cron` each second:

1. `SELECT … FROM cron_schedules WHERE enabled AND next_run_at <= now() FOR UPDATE SKIP LOCKED`.
   One replica locks a due schedule; the others skip it.
2. Insert the job with idempotency key `cron:{name}:{tick_epoch}`: a second guard if
   a tick is ever processed twice.
3. Advance `next_run_at` to the next fire time after `max(tick, now)`, so after an
   outage a schedule fires once, not once per missed tick.

The test `cron_tick_fires_exactly_once_across_concurrent_schedulers` runs eight
schedulers at once against one due schedule.

Schedules saved before migration 0002 kept weekday numbers in the evaluator's own
numbering (Sunday = 1), so `1-5` ran Sunday to Thursday. `conveyor migrate` rewrites
them to standard numbering and logs each schedule whose days change. A schedule it
cannot read is logged and left alone.

## Worker sessions

Every worker, in-process or on a WebSocket, writes a row to `worker_sessions` with
the kinds it can run, refreshes it every 5 s and deletes it when it stops claiming.
A session silent for 15 s no longer counts. Claims never read this table; it only
feeds `conveyor_queue_unclaimed`.

Workers from a release without this table do not announce themselves. During the
first rollout their kinds count as unclaimed until the new workers are up.

Claims read only the kinds the worker has, each through its own part of the index, so a
backlog of kinds nobody runs costs them nothing: 0.5 ms with 200,000 such jobs ready
(PostgreSQL 18, Linux container).

## Pauses and limits

An operator can pause a queue, a kind or a group, and limit a kind's rate and how many
of its jobs run at once. The claim reads both from the database:

```mermaid
sequenceDiagram
    participant W as Worker claim loop
    participant P as Postgres
    W->>P: which kinds have limits? (remembered for 1 s)
    alt none of this worker's kinds
        W->>P: claim statement: skips paused kinds and groups
    else some
        W->>P: BEGIN; lock kind_limits rows (SKIP LOCKED); count running jobs
        W->>P: claim statement with a cap per limited kind
        W->>P: take the tokens; COMMIT
        Note over W,P: nothing claimed but jobs are ready: retry when the next token is due
    end
```

Jobs of a paused group are then parked by the maintenance loop (`settle_pauses`), which
takes them out of the claim indexes, and returned when the group is resumed. ADR-025 has
the reasons.

## Data model

Simplified from `crates/postgres/migrations/`:

```sql
jobs (
  id uuid pk (v7), queue text, kind text, payload jsonb,
  state text check in (available, running, succeeded, dead, cancelled),
  priority smallint, attempt int, max_attempts int,
  run_at timestamptz, timeout_secs int,
  idempotency_key text, request_fingerprint text,
  group_key text, parked boolean,
  lease_token uuid, lease_expires_at timestamptz, locked_by text,
  cancel_requested_at timestamptz,
  last_error text, created_at, started_at, finished_at,
  check ((state = 'running') = (lease_token is not null and lease_expires_at is not null))
)

cron_schedules (
  name text pk, queue, kind, payload, cron text, cron_source text, timezone text,
  priority, max_attempts, timeout_secs, enabled boolean,
  next_run_at timestamptz, last_enqueued_at, created_at, updated_at
)

worker_sessions (
  session_id uuid pk, worker_id text, queue text, kinds text[],
  transport text check in (in_process, websocket),
  started_at timestamptz, last_seen_at timestamptz
)

job_attempts (
  job_id uuid -> jobs on delete cascade, id bigint identity, attempt int, worker text,
  started_at, finished_at, outcome text check in (succeeded, failed, expired, cancelled),
  error text, pk (job_id, id)
)

pauses (queue text, scope text check in (queue, kind, group), name text, pk (all three))

kind_limits (
  queue text, kind text, rate_per_sec float8, burst int, max_running int,
  tokens float8, refilled_at timestamptz, pk (queue, kind)
)
```

| Index | Serves | Why partial |
|---|---|---|
| `jobs_kind_priority_idx (queue, kind, priority desc, run_at, id) WHERE state='available' AND NOT parked` | claim, KEDA query, ready/scheduled gauges | Finished rows (the vast majority) are not in it, so claims stay fast as history grows |
| `jobs_kind_age_idx (queue, kind, run_at, id)`, same condition | the share of each claim reserved for the oldest jobs, lag gauge | Only waiting jobs |
| `jobs_parked_idx (queue, group_key) WHERE state='available' AND parked` | returning the jobs of a resumed group | Only jobs of paused groups |
| `jobs_group_idx (queue, group_key, state, created_at desc, id desc) WHERE group_key IS NOT NULL` | listing, counting, cancelling and retrying a group | Jobs without a group cost nothing |
| `jobs_lease_idx (lease_expires_at) WHERE state='running'` | reaper | Only running jobs, typically a few hundred |
| `jobs_idempotency_idx UNIQUE (queue, idempotency_key) WHERE key IS NOT NULL` | idempotent enqueue | Jobs without a key cost nothing |
| `jobs_finished_idx (finished_at) WHERE state IN (finished states)` | purge | |
| `jobs_created_idx (created_at desc, id desc)` | unfiltered admin listing, keyset pagination | |
| `jobs_state_created_idx (state, created_at desc, id desc)` | listing by state (`?state=dead`), running gauge, finished counts on request | |
| `jobs_queue_created_idx (queue, created_at desc, id desc)` | listing by queue | |
| `jobs_kind_created_idx (queue, kind, created_at desc, id desc)` | listing by kind | |
| `jobs_cancelled_queue_idx (queue) WHERE state='cancelled'` | cancelled count, index-only | |
| `jobs_dead_queue_idx (queue) WHERE state='dead'` | dead gauge, index-only | Dead rows are few next to succeeded ones |

The maintenance loop exports gauges once a second per API replica, so they count
live states only (`gauges`): 0.8 ms with 1,000,000 succeeded rows in the queue,
where the old single-scan query took 324 ms. Succeeded jobs are many, so triggers count
them in `attempt_totals` and `GET /v1/queues/{queue}/stats` reads the count: 0.1 ms with
980,000 of them, where counting the rows took 76 ms (PostgreSQL 18, Linux, 2 cores). The list query adds only the filters present to its
`WHERE` clause, so `?state=dead` uses `jobs_state_created_idx` (0.08 ms, was
219 ms). Measured with `EXPLAIN ANALYZE` on PostgreSQL 18, Ryzen 5 7535HS,
Windows 11.

The check constraint makes an invalid state ("running without a lease") impossible
to write, whatever bug a future change introduces.

Autovacuum on `jobs` runs at 2% dead tuples instead of 20%: every job is updated 2–3
times, so the table churns much faster than a typical OLTP table.

## WebSocket workers

```mermaid
sequenceDiagram
    participant W as Worker (any language)
    participant S as API pod session
    participant P as Postgres
    W->>S: hello {worker_id, queue, kinds, credits}
    S-->>W: hello {session_id, ping_interval_ms, credits}
    S->>P: claim_kinds (SKIP LOCKED, lease 10 s)
    P-->>S: jobs with lease tokens (kept here)
    S-->>W: job {job_id, attempt, kind, payload}
    loop every second
        W->>S: ping {t}
        S-->>W: pong {t}
    end
    loop every lease/3
        S->>P: heartbeat (token)
    end
    W->>S: ack {job_id, attempt, outcome}
    S->>P: complete / fail WHERE lease_token = held token
    Note over S,P: disconnect → held jobs fail as retryable now;<br/>pod dies → leases expire in seconds, the reaper retries
```

A session is a task on the API pod that owns the socket. It claims only the kinds
the worker announced and never more than its free credits, keeps each job's lease
token and renews it, and writes the worker's acks through that token. An ack for
an attempt the session no longer holds (timed out, or reassigned after a lost
lease) is dropped. An idle session waits for a notification that jobs are ready in its
queue, with a poll every second as the safety net. Silence over 2.5 s, a second connection with the same worker
id, or a full outbound buffer ends the session. Details and close codes are in
[USAGE](USAGE.md#workers-in-other-languages-websocket) and ADR-016.

## Authentication

Every `/v1` request passes three checks. `authenticate` finds the key by the hash of its
secret and counts the request against the key's rate. The route's group (producer, worker
or admin) checks the role. The handler checks the queue: from the path, the body, or the job
the id points to. A replica trusts a key it has checked for five seconds, so a busy key
does not add a query to each request; a worker session checks its key every five seconds.

Keys live in the table `api_keys` (id, name, role, queues, rate_per_sec, key_hash unique,
created_at, last_used_at, revoked_at).

## Dashboard

`crates/api/src/ui` renders HTML from templates that are compiled into the binary, with one
stylesheet and one small script. There is no build step and nothing is loaded from elsewhere.

Each page has a part that changes. The page is sent with it filled in, together with a hash of
it. The script then opens a WebSocket and names the page and the hash. Once a second the server
renders that part from the database and sends it if its hash is new. The numbers of all queues
are read at most once a second per replica and shared by everyone who looks.

The browser holds a random session token in an `HttpOnly` cookie; `dashboard_sessions` holds its
hash. Forms and WebSockets are accepted only from the dashboard's own origin.

## Kubernetes topology

| Object | Purpose |
|---|---|
| `Deployment conveyor-api` (2+ replicas) | API + maintenance. `initContainer` runs `conveyor migrate` (advisory-locked). Rolling update with `maxUnavailable: 0`, `preStop` sleep so endpoints drain first |
| `HPA conveyor-api` | CPU 70%, 2–6 replicas |
| `Deployment conveyor-worker` | `terminationGracePeriodSeconds: 35` > drain grace (25 s) |
| `HPA conveyor-worker` | CPU 70%, 2–10 replicas. Works in any cluster |
| `ScaledObject conveyor-worker` (component `keda`, optional) | Replaces that HPA. Replicas = ready jobs / 200, 1–10; scale up fast, down slowly |
| `PodDisruptionBudget` ×2 | Node drains never take all API pods or more than 25% of workers |
| Namespace `pod-security: restricted` | Non-root, no privilege escalation, read-only root FS, all capabilities dropped |

Probes: liveness (`/healthz`) never touches the database, so a Postgres blip does
not restart every pod at once; readiness (`/readyz`) does, so a pod that cannot reach
Postgres stops receiving traffic.

## Failure modes

| Failure | What happens |
|---|---|
| Worker process crashes mid-job | Lease expires within the worker's lease (10 s by default), whatever the job's `timeout_secs`; reaper sets the job back to `available` with backoff; another worker runs it (attempt + 1) |
| Worker pauses past its lease, then resumes | Its heartbeat/complete returns `LeaseLost`; it drops its result. The new owner's result stands |
| A WebSocket worker's lease cannot be renewed in time, or is lost | The session drops the job and sends `cancel`; the reaper retries it |
| No worker has a handler for a kind | The job waits with its attempts intact and shows in `conveyor_queue_unclaimed` |
| Handler panics | Caught as a task `JoinError`; recorded as a retryable failure |
| Operator cancels a running job | The next heartbeat tells the worker; it aborts the handler and records `cancelled`. If the attempt fails or its lease expires first, the job is cancelled instead of retried |
| Handler hangs | Aborted at `timeout_secs`; retryable failure |
| Heartbeats keep failing (database slow or unreachable) | The worker abandons the attempt once its lease would have expired, since the reaper may already have handed the job to another worker |
| Pod gets SIGTERM (deploy, scale-down) | Stops claiming, drains in-flight jobs for 25 s, exits. Jobs still running are retried after lease expiry |
| Postgres unreachable | Claim loop backs off (100 ms → 5 s); API returns 503 `unavailable`; readiness fails; liveness stays green |
| NOTIFY connection drops | Listener reconnects with backoff and wakes workers once; poll interval is the fallback |
| An API pod dies | Others keep serving and keep running maintenance; no leader to re-elect |
| Duplicate enqueue (client retry) | Same idempotency key → same job, `200` instead of `201`; a different request under that key → `409` |

## Observability

Metrics (Prometheus, `/metrics` on `:9090` of API and worker pods):

| Metric | Type | Use |
|---|---|---|
| `conveyor_jobs_total{queue,kind,outcome}` | counter | success / retried / dead / lease_lost rates |
| `conveyor_job_duration_seconds{queue,kind}` | histogram | handler latency |
| `conveyor_job_wait_seconds{queue}` | histogram | time from `run_at` to start: the user-visible delay |
| `conveyor_worker_in_flight{queue}` | gauge | saturation per pod |
| `conveyor_queue_ready / scheduled / running / dead{queue}` | gauge | backlog |
| `conveyor_queue_paused{queue}` | gauge | due jobs held back by a pause; not part of ready or lag |
| `conveyor_queue_lag_seconds{queue}` | gauge | age of the oldest ready job: the alerting metric |
| `conveyor_queue_unclaimed{queue}` | gauge | ready jobs whose kind no live worker takes; refreshed every 15 s |
| `conveyor_reaped_total`, `conveyor_cron_fired_total`, `conveyor_purged_total` | counter | maintenance health |

The `kind` label is the job's kind only if the worker has a handler for it, and
`unknown` otherwise: clients choose kinds, so passing them through would let any
client create unbounded time series. Kinds announced by WebSocket workers get their own
label up to 200 per replica.

Every API replica exports the same `conveyor_queue_*` gauges (each reads the same
table). Aggregate them with `max by (queue)`, never `sum`, which multiplies the
backlog by the replica count.

Logs are structured (JSON in Kubernetes) with job id, kind and attempt. Every HTTP
request carries an `x-request-id` (generated if absent, echoed back). Every SQL
statement starts with a `--sql name` line, so sqlx logs it by name with its
duration: at debug level for all statements (`RUST_LOG=sqlx=debug`), as a warning
when slower than 100 ms. Logs are written by a background thread
(`tracing-appender`), so a slow log pipe never blocks a request or a job.
