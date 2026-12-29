# Design decisions

Each entry gives the decision, the alternatives considered, and the reasoning,
backed by measurements where there are any. Measurements come from `conveyor bench`
on a 12-core laptop running Postgres 18 locally (see the README).

---

<a id="adr-001"></a>

## ADR-001: At-least-once delivery with fencing, not exactly-once

**Decision.** A job may run more than once; handlers must be idempotent. Lease
tokens guarantee that only the current owner can record a result.

**Why.** A worker sends an email, then crashes before writing "succeeded". From the
database's point of view that is indistinguishable from crashing before sending.
The only safe choice is to run it again, so exactly-once execution of external side
effects is not achievable by the queue alone. What *is* achievable:

- **No duplicate execution without a failure.** `SKIP LOCKED` plus an atomic
  claim-and-lease means two healthy workers never get the same attempt. Measured:
  0 duplicates across every benchmark and the 1,000-job, 4-worker integration test.
- **No stale write.** A worker whose lease expired cannot complete or fail the job
  (fencing token). Without fencing, a paused worker could mark a job succeeded while
  its replacement is still running it, or overwrite the replacement's error.

For effects inside the same Postgres, a handler can get exactly-once by doing its
write in a transaction keyed by the job id (an idempotency table). Documented in
USAGE.

---

## ADR-002: Postgres as the queue, not Redis, RabbitMQ or Kafka

| Option | For | Against |
|---|---|---|
| **Postgres (chosen)** | Enqueue in the same transaction as the business write (no dual write); one system to run, back up and monitor; SQL for inspection | Commit rate caps throughput; table churn needs vacuum tuning |
| Redis (Sidekiq, BullMQ) | Very fast | Separate store; durability depends on AOF settings; dual-write problem |
| RabbitMQ | Mature delivery semantics | Separate system; delayed jobs and cron are bolted on; dual write |
| Kafka | Huge throughput, replay | Per-job retry/delay/priority is awkward; a lot to operate for a job queue |

Most product teams' job volume is in the hundreds to low thousands per second, far
below the ~11,000 jobs/s one laptop Postgres sustains here. Below that point, removing
an entire system (and the bugs between two systems) is worth more than headroom.
Above it, see ADR-007.

---

## ADR-003: Claim with `FOR UPDATE SKIP LOCKED`, in batches, from one loop per worker

**Alternatives.**

- *Plain `FOR UPDATE`*: concurrent claimers queue behind each other's row locks;
  throughput collapses to one claimer at a time.
- *Advisory locks* (`pg_try_advisory_lock(id)`): works, but locks live outside the
  row and must be released explicitly. Leaks under connection-pool reuse are a
  classic bug.
- *Optimistic `UPDATE … WHERE state='available'` and retry on conflict*: high
  contention on the head of the queue; most attempts fail under load.

`SKIP LOCKED` lets each claimer take the next rows nobody else has locked, so N
claimers proceed in parallel. The claim is one statement (CTE + `UPDATE … RETURNING`),
so the "pick" and the "lease" are atomic.

**Batching.** Each worker runs one claim loop that takes up to `free slots` jobs per
query instead of one query per slot. With 4 workers × 32 slots that is about 4
claim queries per round instead of 128. The batch is bounded by free slots, which is
the backpressure: a worker never leases more than it can start.

---

## ADR-004: Leases with heartbeats, not a transaction held open while the job runs

Holding the row lock for the job's lifetime (`BEGIN; claim; run handler; COMMIT`) is
simple and auto-releases on crash, but:

- It pins **one database connection per running job**. 20 workers × 32 slots = 640
  connections; Postgres degrades well before that.
- Long transactions hold back the vacuum horizon. On a high-churn table this causes
  bloat for every other query.
- Job length is capped by `idle_in_transaction_session_timeout` / statement timeouts.

A lease is a column (`lease_expires_at`) plus a token. The connection is used only
for the claim, a heartbeat every third of the lease, and the final update. Crash
detection costs up to one lease length of delay, which is the trade-off; ADR-015
keeps that short.

---

## ADR-005: The database is the only clock

Lease expiry, retry times (`run_at = now() + backoff`) and readiness (`run_at <= now()`)
are all computed with Postgres `now()`. The application computes only a
*duration* (the backoff) and sends it as seconds.

If app servers computed timestamps, a pod whose clock runs 30 s fast would schedule
retries early and make other workers' leases look expired. NTP drift of seconds
across a fleet is normal; with one clock it does not matter.

---

## ADR-006: Leaderless maintenance

The reaper, cron scheduler and purge run in **every** API replica. Each step locks
the rows it processes with `FOR UPDATE SKIP LOCKED`, so replicas split the work and
never double-process a row.

The alternative, electing a leader (advisory lock, Kubernetes Lease object), adds a
failure mode: when the leader dies, maintenance stops until re-election, and
split-brain bugs are possible. With leaderless maintenance, losing a replica just
means one fewer participant. Verified by the cron test: 8 concurrent schedulers, one
due tick, exactly one job.

---

<a id="adr-007"></a>

## ADR-007: Throughput limits and the scaling path

Drain throughput for no-op jobs, from one early session on a noisy laptop. Read it for
the shape, not the values; the README has the current numbers:

| Workers (× 32 concurrency) | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| jobs/s | 5,400 | 8,000 | 8,300–12,700 | 9,000–11,600 |

Throughput flattens after about 4 workers. Each job costs one claim (amortized over a
batch) plus one `UPDATE` to complete, and each `UPDATE` is its own commit with a WAL
flush. The ceiling is the database's commit rate, not the workers. Slow-statement
logs during the 8-worker runs show commits occasionally stalling for about 1 s on the
laptop disk.

For real jobs that take milliseconds to seconds, workers are the bottleneck long
before Postgres, so adding workers scales nearly linearly. For no-op-sized jobs at
higher rates, the next steps in order of effort are:

1. **Batch completions.** Done, see ADR-029.
2. **`SET LOCAL synchronous_commit = off`** for completion statements only. Losing the
   last few milliseconds of completions on a Postgres crash means those jobs run
   again, which at-least-once already allows. Enqueue stays synchronous.
3. **Move finished jobs out of the hot table** (insert into `jobs_history`, delete
   from `jobs`), or partition `jobs` by state. The claim index already ignores
   finished rows; this removes vacuum pressure too.
4. **Shard queues across databases.** Queues are independent, so `queue → database`
   is a clean partition key.

Past roughly 50k jobs/s sustained, a log-based broker is the right tool.

---

## ADR-008: Autoscale workers on queue depth (KEDA), the API on CPU (HPA)

Workers mostly wait on I/O (HTTP calls, SMTP). A worker with 32 jobs waiting on a slow
partner API uses almost no CPU, so a CPU-based HPA would not add workers while the
backlog grows. KEDA's PostgreSQL scaler runs
`SELECT count(*) … WHERE state='available' AND run_at <= now()` (served by the claim
index) and targets 200 ready jobs per replica. It scales up 100% every 15 s and down
at most 25% per minute after a 2-minute window, so bursts get capacity fast and
brief lulls do not cause thrashing.

The API is request/response and CPU-bound on JSON and TLS, so CPU is the right signal
there.

*Changed by ADR-031: KEDA is now an optional component, and its query counts with
`ready_jobs()`, which leaves out paused jobs.*

---

## ADR-009: LISTEN/NOTIFY for wakeups, polling as the fallback

Pure polling forces a choice between latency (poll often, burn queries) and load
(poll rarely, jobs wait). NOTIFY gives push latency at no idle cost:

| Mode | Idle queries per worker | Pickup latency |
|---|---|---|
| Poll every 1 s | 1/s | ~500 ms average |
| **NOTIFY + 1 s poll fallback** | 1/s | **p50 1.5–1.6 ms, p99 3.7–4.9 ms** (measured) |

NOTIFY is not durable: messages sent while the listener is reconnecting are lost.
That is fine because it is only a hint. The poll still runs, and the listener wakes
the worker once after every reconnect. NOTIFY is also transactional, so it never
announces a job that rolled back.

---

## ADR-010: Exponential backoff with equal jitter

Without jitter, 1,000 jobs that failed together during an outage retry together:
a thundering herd on the recovering service. Full jitter (`rand(0, d)`) spreads them
best but can retry immediately. Equal jitter (`d/2 + rand(0, d/2)`) spreads them over
half the window and guarantees a minimum wait. Defaults: base 2 s, cap 1 h. The
policy is a pure function with the random number injected, so it is unit-tested
exactly.

---

## ADR-011: Rust, and generics over `dyn` for the store

**Rust.** A job queue is long-running infrastructure: predictable memory (no GC
pauses that would look like dead workers and trigger lease expiry), cheap
concurrency (thousands of in-flight jobs as Tokio tasks), and a type system that
makes invalid states hard to write (`JobState` is an enum, `Lease` is required to
complete a job).

**Generics.** `Worker<S: JobStore>` and `router::<S>` are monomorphized: no vtable,
no boxing of every future. The trait uses `impl Future + Send` return types (native
async in traits). Handlers, by contrast, *are* boxed (`Arc<dyn Fn>`), because the
registry stores different closures in one map, and one allocation per job is
negligible next to a database round trip.

---

## ADR-012: Migrations in an init container, guarded by an advisory lock

Every API pod runs `conveyor migrate` before starting. sqlx takes a Postgres advisory
lock, so with 5 pods rolling out, one migrates and the others wait and then find
nothing to do. No separate Job to order or clean up.

The cost is discipline: during a rolling deploy old and new pods run together, so
every migration must be backward compatible (expand, deploy, then contract in a
later release). Destructive changes are never made in the same release that stops
using a column.

---

## ADR-013: One table with partial indexes, not a table per state

Separate tables (`ready_jobs`, `running_jobs`, …) make each query small but turn
every transition into a delete + insert across tables. A single table with partial
indexes gets the same effect for reads (the claim index contains only available
rows), and each transition is a single-row `UPDATE`. The state machine is enforced
with a `CHECK` constraint that ties `running` to having a lease.

---

## ADR-014: Keyset pagination for listings

`OFFSET 10000` makes Postgres read and discard 10,000 rows. The list endpoint
returns `next_before` (the last job's `created_at` and id, so it outlives the row) and the next page queries
`(created_at, id) < (cursor's created_at, id)` on the `(created_at desc, id desc)`
index, so every page costs the same regardless of depth, and rows inserted
meanwhile do not shift pages.

---

## ADR-015: A short lease, separate from the execution timeout

Until this change the lease was the job's `timeout_secs` (300 s by default): one
number meant both "how long may this run" and "how long does a silent worker keep
the job". A worker killed by the OOM killer left its jobs stuck for up to five
minutes.

Now the worker leases jobs for `lease` (default 10 s, `--lease-secs`) and renews
every third of it; `timeout_secs` only bounds the run, enforced by the worker. A
crashed worker's jobs are retried about one lease after the crash, with no new
protocol: claim and heartbeat take the lease length as a parameter.

Costs and limits:

- A heartbeat every ~3 s per running job instead of every 100 s. At 1,000 running
  jobs that is ~330 small updates per second.
- A worker whose heartbeats fail for a whole lease (database slow, network
  partition) abandons the attempt, because the reaper may already have given the
  job to another worker. Very short leases turn network jitter into reruns, so the
  minimum is 1 s.
- Mixed releases are safe: an old worker still extends its leases by
  `timeout_secs`, the reaper only compares `lease_expires_at` with `now()`.

---

## ADR-016: Workers in any language over a WebSocket, leases kept on the server

Handlers in Rust link `conveyor-runtime`. Teams writing Node, Python or Go need
another way in that keeps the same guarantees.

Options considered:

| Option | For | Against |
|---|---|---|
| Each language talks SQL directly | No server code | Every client reimplements claim, heartbeat and fencing, and needs database credentials |
| HTTP polling (`POST /claim`, `POST /ack`) | Simple, stateless | Latency is the poll interval; a lease token crosses the wire and must be kept by the client; crash detection is still lease expiry |
| **WebSocket session** | Push, one connection per worker, disconnect is detected in seconds | A stateful connection per worker on the API pods |

Decision: `GET /v1/workers/connect`. The API pod claims on the worker's behalf
(`claim_kinds`, only the kinds announced in `hello`), keeps the lease tokens and
renews them, and sends each job with its id and attempt. The worker acks by id
and attempt; the server writes through the token it holds, so the fencing rule is
the same as for in-process workers and a stale ack is rejected.

- Liveness is application-level: the worker sends a `ping` every second and the server
  answers with `pong`, a sweep every 500 ms, close 4000 after 2.5 s of silence. WebSocket control pings are not
  enough because browsers and some client libraries hide them. The worker pings, not the
  server, because the worker also has to notice a dead connection. All timings are
  settings; tight values turn packet loss into reruns.
- Flow control: at most `credits` unacked jobs per worker. Frames go through a
  bounded queue; a worker that stops reading is closed with 4004 instead of
  growing server memory.
- One session per worker id: a reconnect replaces the old session (4001).
- On disconnect the session's jobs fail as retryable at once. If the API pod
  itself dies, its leases are short (ADR-015) and the reaper recovers the jobs in
  seconds.
- On shutdown sessions send `drain`, wait up to 20 s for acks, then close (1001);
  `serve` waits for them before exiting, since upgraded connections outlive the
  HTTP server's graceful shutdown.
- The protocol is versioned (`protocol: 1` in `hello`); a server rejects versions
  it does not speak (1008).

---

## ADR-017: `time` for timestamps, and our own cron evaluator

`chrono` is flagged as unmaintained (RUSTSEC-2026-0543), and the `cron` crate depends
on it. sqlx supports `time` directly, so only cron stood in the way.

A normalized expression is six fields of numbers, ranges, lists and steps, so the
evaluator is six bit masks and a scan over days (`core/src/cron_eval.rs`, no
dependencies beyond `time`). Before the old crate was removed, both were compared on
74,836 fire times from about 18,700 random expressions, with no difference.

Stored expressions keep the old crate's weekday numbering (Sunday = 1), so a release
that still uses the crate reads them correctly during a rolling deploy.

---

## ADR-018: A reused idempotency key is an error unless the request is the same

The first version returned the original job for any repeat of a key. A caller that
reuses a key by mistake (a constant, a truncated id) then believes its second job was
enqueued, and nobody notices. Each keyed job now stores a SHA-256 of the request; a
repeat must match it or gets `409`. `delay` is hashed as sent, so retrying the same
relative delay later is still the same request.

---

## ADR-019: Cancelling a running job is a request, not a kill

The server cannot reach into a worker, and clearing the lease from outside would look
like a crash and lose the reason. So `cancel` sets `cancel_requested_at`, the next
heartbeat returns it, and the worker stops the handler and ends the job through its
own lease. That takes up to a third of the lease, about 3 s. A job that finishes before the
worker sees the request stays `succeeded`: its effects happened.

---

<a id="adr-020"></a>

## ADR-020: A tenth of each claim ignores priority

Strict priority starves: if urgent jobs arrive as fast as workers finish them, a
low-priority job never runs. Ageing (raising priority with time) needs constant
updates or an expression that no index can serve. Instead each claim takes a share of
its slots by `run_at` alone, from a second partial index. For small claims the share
is settled at random, so one slot at a time still averages out.

The cost is that index: `conveyor bench` with empty jobs drained about 15% slower with
it. `--oldest-percent 0` brings back strict priority, though not the index cost.

---

## ADR-021: Schedules in local time

`30 2 * * *` means a time of day and `*/15 * * * *` means an interval, and daylight
saving needs a different answer for each. A schedule that runs every hour follows
elapsed time. Any other fires once per matching day: at the first of two
occurrences, or shifted by the gap when the time does not exist. Timezone data is
compiled in (`jiff`), so replicas on different base images agree.

---

## ADR-022: Renovate for updates, merging them only by choice

One configuration (`.github/renovate.json`) covers crates, npm, images and actions, pins
included. Minor and patch updates arrive as one pull request for actions and one for the
rest, and a release is proposed only once it is three days old. The kubeconform version
and checksum in `ci.yml` are still updated by hand.

Dependabot, used before, needed no setup. The cost of Renovate is a token that can write
to the repository, stored as the `BOT_TOKEN` secret. Without it the workflow only prints
a warning.

Merging green updates automatically would put code on `main` that nobody read. The
workflow for it exists but runs only when the repository variable `ENABLE_AUTO_MERGE` is
`true`, waits for every check, merges only the commit that was checked, and leaves major
versions to a person.

---

## ADR-023: Attempts are recorded when they end, in the same statement

A job row shows only its last error. `job_attempts` keeps one row per attempt. Writing
it at the claim and updating it at the end would add two writes per attempt; the job row
already holds the worker and start time of the running attempt, so one insert at the end
is enough. It is part of the statement that ends the attempt, so a stale worker, whose
update matches nothing, leaves no row.

The cost is that insert: completing jobs one by one was about 16% slower in a
micro-benchmark, a third of it for the foreign key that deletes the history with its job.

---

## ADR-024: Claims read each kind separately

The first claim index had no kind. A claim walked past every ready job of kinds its
worker does not handle: 36 ms with 200,000 of them. With `(queue, kind, priority, ...)`
a claim reads only its own kinds and merges them by priority. The same case takes
0.5 ms for one kind and 1.2 ms for twenty.

Locking the full limit of every kind and keeping the best would hide the surplus from
other workers for a moment. For several kinds the statement first reads, without locks,
how the best jobs are spread, and locks that many of each.

The statement is long enough that Postgres spent more time planning than running it. The
pool therefore forces generic plans, which means every statement must be written so that
one plan fits all values.

---

## ADR-025: Pauses and limits live in the database and are read by the claim

Pushing settings to workers leaves a time in which some have the old ones. The claim
statement reads `pauses` itself, so a pause holds for every claim that starts after it.
A notification wakes workers on a resume.

**Limits.** A limited kind has a row with a token bucket. A claim locks the row, counts
what may start, claims, and takes the tokens in one transaction, so any number of workers
together stay within the limit. Three details keep that cheap:

- Queues without limits use the plain statement. Processes remember which kinds are
  limited for a second; a stale memory is safe, because the statement leaves alone a
  limited kind it got no allowance for.
- A claim skips a limit row another claim holds, so other kinds never queue behind it.
- A claim that finds jobs held back by a limit says when to try again, so a rate is used
  up without waiting for the poll.

A limit belongs to one kind in one queue. Retries count as starts. Jobs held back by a
limit still count as ready, so they can scale workers up.

**Paused groups.** A kind or a queue is skipped as a whole. The jobs of a paused group sit
between others, and checking them one by one took 270 ms with 200,000 of them. The
maintenance loop therefore parks them: a parked job is not in the claim indexes, and the
claim is back to 0.7 ms. Parking is only about speed. Until it is done, and for jobs that
arrive later, the check in the claim holds the pause.

---

## ADR-026: API keys with a role, stored as a hash

One shared token meant that every producer could cancel jobs, read other queues and
connect as a worker, and that replacing it stopped everyone at once. Producers may also
reach the API over the public internet, where a leaked secret must do little and be easy to
turn off.

- **Three roles, not a permission list.** They match the three kinds of client. Queues can
  be limited per key. A finer list would have to be understood by whoever creates a key.
- **A fast hash.** Slow password hashes protect secrets that can be guessed. A key is 256
  random bits, so SHA-256 is enough and costs nothing per request.
- **Checked, then trusted for five seconds.** Without a cache every request adds a query.
  The price is that a revoked key works a moment longer. A worker's connection outlives any
  request, so its session asks again every five seconds and closes with 4005.
- **Rate limits in memory, per replica.** They protect the API from one client, and a
  shared counter would cost a write per request. With several replicas a key gets its rate
  on each.
- **A job in a foreign queue is `404`.** `403` would confirm that the id exists.
- **No accidental open API.** Without a root token or an admin key `serve` stops with an
  explanation. `--dev-no-auth` has to be asked for.

The root token stays. It creates the first keys and lets existing installations upgrade
without a change.

---

## ADR-027: SDKs on top of the public protocols, held together by one test

A service in another language had to write reconnects, heartbeats, retries and shutdown itself,
and each of those is easy to get subtly wrong.

- **A protocol crate.** The message types are in `conveyor-protocol`, used by the server and by
  the Rust client. TypeScript has its own copy of the types.
- **One test for all SDKs.** Types do not show whether two clients behave the same. Each SDK has
  a small program, and `tests/conformance.rs` drives all of them through the same scenarios
  against a real server: every outcome, cancel, timeout, drain, a server restart, a refused and
  a revoked key. The TypeScript one runs on Node and on Bun.
- **Always an idempotency key.** A client cannot tell a lost request from a lost answer. The
  SDKs therefore add a key to every job, so that they can retry.
- **`drain` in both directions.** A worker that stops tells the server first. Otherwise jobs
  would arrive while it closes, and count as failed attempts.
- **The server times jobs out.** It sends `cancel`, so a job has one clock and one outcome.

The in-process worker (`conveyor-runtime`) stays for services that share the database: one hop
less, and no API in between.

---

## ADR-028: Jobs delivered over HTTPS

Edge functions run when a request comes in and cannot keep a WebSocket. conveyor calls them
instead: a handler in the ordinary worker sends the job and turns the answer into an outcome.

- **One endpoint per kind, configured at the worker.** A URL in the payload would let anyone who
  can enqueue make conveyor call any host. A table with an API to edit it would put signing
  secrets in the database in plain text, since signing needs them back. A file from the secret
  store has neither problem. The price is a restart to change it.
- **Private addresses are refused on the resolved address.** The connection uses the address
  that was checked, so a name cannot change in between. Redirects and proxies would bypass the
  check, so neither is used.
- **HMAC with a timestamp**, over exactly the bytes that are sent. The timestamp stops replays
  of old requests; `job_id` handles repeats within the window.
- **`Retry-After` only lengthens the wait.** It is capped at 24 hours, so a receiver cannot
  park a job for good.

TLS for this, the Rust client and the database is one stack: rustls with aws-lc-rs.

---

## ADR-029: Completions share a statement, and triggers count them

**Batches.** Each completion was its own commit, and commits limit throughput (ADR-007). Two
tasks per process now write them. While one statement runs, the next completions gather and go
out together, up to 256. A fixed wait of a few milliseconds would build larger batches, but
make every job on a quiet system slower; this way a lone completion is written at once.

- Every row is checked against its own lease token. The statement returns what it completed.
- Rows locked by another transaction are skipped and completed one by one. Waiting for one lock
  while holding others could deadlock with a group cancel.
- `synchronous_commit` stays on: a caller hears "completed" only after the commit.
- If a statement fails, none of its jobs is completed, and their leases bring them back.

**Counters.** Triggers add up how attempts ended in `attempt_totals`: per statement, so a batch
costs one update, and in eight slots per queue, so workers rarely wait for each other. Being
triggers, they also count for workers of the previous release during a rollout. Cancelled jobs
are counted from a partial index, because a waiting job that is cancelled has no attempt.

`conveyor bench`, 20,000 jobs, 4 workers × 32, PostgreSQL 18, Linux, 2 cores, four runs of each
in turn, no duplicates in any:

| | Before | After |
|---|---|---|
| Drain | 5,140–5,640 jobs/s | 7,720–8,650 jobs/s |
| Pickup p99 | 1.5–2.3 ms | 1.4–2.1 ms |
| Bulk enqueue | 71,400–74,200 jobs/s | 61,000–62,200 jobs/s |

"After" includes the cost of the counters. Enqueueing got slower because of the index for
searching jobs by kind.

---

## ADR-030: The dashboard is rendered by the API

- **HTML from the server, no separate app.** One binary to deploy, no second build, no package
  tree to keep patched. Pages work without JavaScript, except for live updates.
- **Live updates send state, not events.** Once a second the server renders the changing part of
  the page and sends it if it is new. Following a "last seen" id or time would miss a transaction
  that started earlier and committed later. It also needs no rendering code in the browser, so
  job data is escaped in one place.
- **Rates come from the counters** of ADR-029, read while someone looks. A history in the
  database would cost writes all the time; Prometheus already keeps one.
- **Bulk actions are bounded and confirmed.** At most 10,000 jobs per call, newest first, after a
  page that says how many it will be.
- **A session instead of the key in the cookie.** A stolen cookie is worth at most 12 hours, and
  nothing on the API.

---

## ADR-031: The base manifests need no add-on

The base used to contain a `ScaledObject`, so `kubectl apply` failed on a cluster without KEDA.

- **CPU autoscaler for workers in the base, KEDA as a Kustomize component.** The CPU autoscaler
  is the weaker signal (ADR-008), but it works anywhere. The component deletes it and adds the
  `ScaledObject`, because two autoscalers on one Deployment work against each other.
- **Smaller pools and maximums.** 10 connections per pod, at most 6 API pods and 10 workers.
  Every pod at its maximum, in the middle of a rollout, needs 200 connections. Before, the
  autoscalers could ask for more than a normal Postgres allows.
- **Both an Ingress and a Gateway route as examples.** ingress-nginx is retired, but many
  clusters still run it.
- **The deployment is tested as a deployment.** `deploy/smoke-test.mts` uses only the public API
  and `kubectl`. CI runs it on kind, with the image it just built.
