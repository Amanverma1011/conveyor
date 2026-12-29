# Explaining conveyor in an interview

## The 60-second pitch

> "I built a durable background-job queue in Rust that uses only Postgres for
> coordination, no Redis or Kafka. Services enqueue work over HTTP, or in the same
> database transaction as their business write, which removes the dual-write problem.
> Workers claim jobs with `SELECT FOR UPDATE SKIP LOCKED`, hold a lease with a fencing
> token, and heartbeat it. If a worker crashes, the lease expires and the job is
> retried elsewhere, and a stale worker that wakes up late can't overwrite the
> result. It runs on Kubernetes with workers autoscaled on queue depth (KEDA) or CPU. On my
> laptop it drains about 11,000 jobs a second with under 5 ms p99 pickup latency, and the
> benchmark verifies zero duplicate executions."

The throughput was measured before a tenth of each claim went to the oldest jobs and
before attempts were recorded; each cost about 15% on empty jobs (ADR-020, ADR-023). Say
so if asked.

Then stop and let them pick a thread.

## Draw this on the whiteboard

```
 client ──POST /v1/jobs──► API pods ──INSERT + NOTIFY──► Postgres ◄── KEDA counts ready jobs
                              │ reaper, cron (every pod, SKIP LOCKED)    │      └─► scales workers
                                                                       ▼
                                worker pods: claim (SKIP LOCKED, lease token)
                                             → run handler → heartbeat → complete(token)
```

Then the state machine: `available → running → succeeded | available (retry) | dead`,
plus `cancelled` from `available` or `running`.

## Deep dives you should be able to do

### 1. How do two workers not grab the same job?
The claim is one statement: a CTE (two, with the oldest-first share) selects the next N available ids `ORDER BY
priority DESC, run_at, id LIMIT N FOR UPDATE SKIP LOCKED`, and the `UPDATE` sets them
to running with a fresh `gen_random_uuid()` lease token. `FOR UPDATE` locks the rows;
`SKIP LOCKED` makes other claimers skip locked rows instead of waiting, so 16
claimers get 16 disjoint batches in parallel. Plain `FOR UPDATE` would serialize them.
*Proof:* test `concurrent_claimers_never_get_the_same_job` (16 claimers, 2,000 jobs).

### 2. What happens if a worker dies mid-job?
Its lease (`lease_expires_at`) stops being extended. The reaper, running in every API
pod, finds running jobs with expired leases (`FOR UPDATE SKIP LOCKED` again), and
sets them back to available with backoff, or to dead if out of attempts. Worst-case
detection time is the lease (10 s by default, renewed every ~3 s), not the job's
`timeout_secs` (ADR-004, ADR-015). *Proof:* test
`a_crashed_workers_job_is_retried_within_seconds`.

### 3. What is a fencing token and why do you need it?
Worker A claims a job, then freezes (a long GC pause, a VM migration, a network
partition) past its lease. The reaper gives the job to B. A wakes up and tries to
mark it done. Every write includes `WHERE lease_token = $mine AND state = 'running'`;
A's token was cleared, so it updates 0 rows and gets `LeaseLost`. Without it, A
could mark a job succeeded while B is still running it. This is the same idea as
Martin Kleppmann's fencing tokens for distributed locks.

### 4. Is it exactly-once?
No, it's at-least-once, and nothing that has external side effects can be
exactly-once: if the worker sends the email and dies before recording it, retrying is
the only safe choice. What I *do* guarantee: no duplicates without a failure, no
stale writes (fencing), and idempotent enqueue. Handlers are idempotent, using the
job id as an idempotency key downstream. That's the same contract as Sidekiq.

### 5. Why Postgres and not Redis or Kafka?
Transactional enqueue (the job commits with the order or not at all), one less
stateful system, and SQL for debugging. The cost is a throughput ceiling around
the database's commit rate. I measured where it flattens, about 10–12k jobs/s on a
laptop, and I know the next steps (ADR-007), after batching completions (ADR-029):
`synchronous_commit = off` for completions only, moving finished rows out of the hot
table, sharding queues across databases. Past ~50k/s I'd use Kafka.

### 6. How does it scale on Kubernetes?
API: stateless, HPA on CPU. Workers: an HPA on CPU in the base manifests, because it works in
any cluster, and as an option KEDA, which scales on `count(*)` of ready jobs, served
by a partial index, targeting 200 per replica. That is the better signal than CPU, because I/O-bound workers
sit at low CPU while the backlog grows. Scale up fast (100% per 15 s), down slowly
(25% per minute after 2 minutes) to avoid flapping.

### 7. How do deploys avoid losing or duplicating work?
SIGTERM triggers a cancellation token: the worker stops claiming, waits up to 25 s for
in-flight jobs, then exits. The pod's grace period is 35 s, so Kubernetes never
SIGKILLs mid-drain. Anything still running is retried after lease expiry. The API
pod's `preStop` sleep lets the Service remove it from endpoints before it stops
accepting. Migrations run in an init container under an advisory lock, and are
written expand/contract because old and new pods overlap.

### 8. Why does the database own the clock?
Leases and retry times use Postgres `now()`; the app only sends durations. A pod with
a fast clock would otherwise schedule retries early or think healthy leases had
expired.

### 9. How do cron jobs fire once with 5 API replicas?
Each replica's maintenance tick does `SELECT due schedules FOR UPDATE SKIP LOCKED`, so
only one replica holds each due schedule. The job it inserts has idempotency key
`cron:{name}:{tick}` as a second guard. Missed ticks after an outage fire once, not
once per tick. Tested with 8 concurrent schedulers.

### 10. Why NOTIFY if you also poll?
NOTIFY gives ~1.5 ms median pickup (measured p99 under 5 ms) without hammering the database, but it
isn't durable: notifications during a reconnect are lost. So it's a hint, and a 1 s
poll is the safety net. NOTIFY is transactional, so it never announces a job that
rolled back.

### 11. How does a Node or Python worker use it?
Over a WebSocket at `/v1/workers/connect`. The API pod claims on the worker's
behalf, keeps the lease tokens and renews them, and sends jobs by id and attempt;
the worker acks. Writes still go through the token, so fencing is unchanged and a
stale ack is rejected. Application-level ping/pong closes a silent socket in 2.5 s
and its jobs are retried at once; credits bound unacked jobs; a reconnect with the
same worker id replaces the old session. *Proof:* `tests/sockets.rs`
(ADR-016). For TypeScript and Rust the SDKs do this; one conformance test runs both
through the same scenarios, a server restart included (ADR-027).

### 12. How do you cancel a job that is already running?
The server can't reach into a worker, and clearing the lease would look like a crash. So
cancel records a request and answers `202`; the worker's next heartbeat (within about
3 s) returns it, the worker aborts the handler and ends the job through its own lease.
A job that finishes first stays `succeeded`, because its effects happened. *Proof:*
`tests/cancel.rs` (ADR-019).

### 13. What if a client reuses an idempotency key by mistake?
Each keyed job stores a hash of the request. The same request gets the original job
back; a different one gets `409`. Returning the old job would hide the bug: the caller
would think the second job was enqueued (ADR-018).

### 14. How does a rate limit hold across 20 workers?
The limit is a token bucket in one database row per kind. A claim locks the row, refills
it by the database clock, claims at most that many jobs, and takes the tokens before it
commits, so two workers can never spend the same token. Concurrency limits work the same
way with a count of running jobs. Only claims of a limited kind queue up, and a claim that
has other work skips a busy row instead of waiting. *Proof:* `tests/limits.rs`; without
the row lock, 22 jobs ran under a limit of 7 (ADR-025).

### 15. How do you know the limit tests would catch a race?
They fail without the lock. With the row lock taken out of the claim, 22 jobs ran under a
limit of 7 and 116 started where 91 were allowed. The claims start behind a barrier, each
from a store of its own, like separate processes.

### 16. How are API clients authenticated?
With keys that have a role and, if wanted, a list of queues. The database holds only a hash,
so a stolen backup opens nothing. Each replica caches a key for five seconds, which keeps
the check off the hot path and bounds how long a revoked key still works; an open worker
connection is checked again every five seconds. *Proof:* `tests/access.rs` calls every
route with every role (ADR-026).

### 17. How do you run a job on a platform without long-lived connections?
conveyor sends it over HTTPS, signed with HMAC and a timestamp. The dangerous part is making
the queue call arbitrary hosts, so endpoints are configured per job kind and never come from
the payload, and the resolved address is checked and then used for the connection. *Proof:*
`tests/delivery.rs`, and the address list in `crates/delivery/src/address.rs` (ADR-028).

### 18. How does the dashboard stay live without missing a change?
It sends state, not events. Once a second the server renders what is in the database and sends
it if it differs from what the browser has. Following a "last seen" id or time would miss a
transaction that started earlier and committed later. *Proof:* `tests/dashboard.rs` commits a job
late and sees it arrive (ADR-030).

### 19. How do you complete many jobs in one statement without breaking fencing?
Every row is checked against its own lease token, and the statement returns the ids it
completed; the others are reported as lost. Rows that someone else has locked are skipped and
completed one by one, because waiting for a lock while holding many invites deadlocks. *Proof:*
`tests/operator.rs` (ADR-029).

## Code-quality talking points

- **Hexagonal layout.** The `JobStore` trait lives in `core`; the runtime and API are
  generic over it and never import sqlx. The core crate has no IO, so its rules are
  pure functions with unit tests (the retry policy takes the random number as a
  parameter so it's deterministic in tests).
- **Make invalid states unrepresentable.** `JobState` enum; a `Lease` value is
  required to complete a job; a DB `CHECK` ties `running` to having a lease.
- **Boundary validation** in one place (`NewJob::validate`) before any SQL; DTOs
  with `deny_unknown_fields`; the lease token is never serialized by the API.
- **Errors map once.** `CoreError` → exactly one HTTP status; storage errors are
  logged with detail but returned as a generic 503, so nothing internal leaks.
- **Failure isolation.** Each handler runs in its own task: panics become retryable
  failures; timeouts abort the task.
- **Gates.** `clippy::pedantic` with warnings as errors, `unsafe_code = "forbid"`,
  cargo-deny, CodeQL, gitleaks, dependency review, kubeconform, and a CI benchmark that
  fails on any duplicate execution.

## Questions to expect (with short answers)

| Question | Answer |
|---|---|
| What breaks first at 10x load? | Commit rate on completions. Completions are already batched; next is async commit for them |
| What if Postgres goes down? | API returns 503, readiness fails, workers back off; liveness stays green so pods aren't restarted. Nothing is lost: all state is in Postgres. HA comes from a managed primary/standby |
| Table bloat? | Each job is updated 2–3 times. Autovacuum at 2% for `jobs`, partial indexes so the claim path ignores dead history, batched purge after retention |
| A poison job that always crashes the worker process? | It burns its attempts via lease expiry and ends up dead, visible in `conveyor_queue_dead`. In-process panics are already caught |
| Priority starvation? | A tenth of each claim is taken oldest first whatever the priority, from its own partial index. Ageing would need constant updates or an expression no index can serve (ADR-020). Separate queues per class also work |
| Fairness between tenants? | A group per tenant can be paused or cancelled alone; limits are per kind, so a noisy tenant needs its own queue |
| Why not hold the row lock while the job runs? | One connection per running job and long transactions blocking vacuum (ADR-004) |
| How do you test concurrency? | Integration tests against real Postgres with many concurrent tasks: claimers, idempotent enqueues, cron schedulers; plus the benchmark's exactly-once check |

## What I'd build next

None of this exists yet.

1. Async commit for completions, measured with `conveyor bench` on a quieter machine than a
   laptop.
2. Job dependencies (run B after A) via a `depends_on` column.
