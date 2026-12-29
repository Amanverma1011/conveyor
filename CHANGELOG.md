# Changelog

Changes that matter to someone running conveyor or building on it. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org).

## [Unreleased]

Nothing has been released yet: there is no version tag, and the workspace version is
0.1.0. This entry covers the history from the first commit (2026-12-22).

### Added

- Durable job queue on PostgreSQL: enqueue over HTTP, claim with `SKIP LOCKED`, lease
  tokens as fencing, retries with backoff and jitter, dead jobs, priorities, delayed
  jobs, idempotency keys, cron schedules, queue stats and Prometheus metrics.
- The `conveyor` binary with `migrate`, `serve`, `work` and `bench`, a container image,
  a Compose file, and Kubernetes manifests with autoscaling on queue depth.
- Workers in any language over a WebSocket at `GET /v1/workers/connect`.
- SDKs for Rust (`crates/client`) and TypeScript (`sdk/typescript`), with samples.
- Jobs delivered over HTTPS to configured endpoints, signed (`--endpoints-file`).
- `POST /v1/jobs/batch`: up to 500 jobs, all or none.
- `enqueue_in`: enqueue from Rust inside your own transaction.
- Cancelling a running job. The API answers `202` and the worker stops the handler at
  its next heartbeat.
- Schedules take a timezone, priority, max attempts and timeout.
- `--oldest-percent` (default 10): a share of each claim goes to the oldest ready jobs,
  so urgent jobs cannot starve the rest.
- `conveyor_queue_unclaimed`: ready jobs whose kind no live worker can run.
- Attempt history: `GET /v1/jobs/{id}/attempts` lists every attempt with its worker,
  times, outcome and error.
- Groups: an optional `group_key` per job, with routes to list, count, cancel, retry and
  pause all jobs of a group.
- Pausing a queue, a kind or a group while workers run, and `conveyor_queue_paused`.
- Limits per kind over all workers: rate with burst, and jobs running at once.
- API keys with a role (`producer`, `worker`, `admin`), optional queue limits and a request
  rate: `conveyor keys` and `/v1/keys`. `CONVEYOR_API_TOKEN` is now the root token.
- Dashboard at `/ui`: live queues, job search, attempts, workers and schedules, with retry,
  cancel, pause, resume and run now.
- `jitter_secs` for schedules, and routes to pause, resume and run them.
- `kind` as a filter when listing jobs.
- Kubernetes: a KEDA component, a production overlay with an Ingress and a Gateway route, and
  `deploy/smoke-test.mts`, which checks a running deployment.
- `--socket-*` settings for the timings of worker connections.
- On the worker WebSocket, `drain` from the worker and `retry_after_secs` in an `ack`.
- Alert rules and dashboard queries in `deploy/monitoring`.
- `cargo docker-build` and `cargo docker-push`, an `.env.example`, and a dependency
  layer in the image build.

### Changed

- **Breaking:** `serve` does not start without a root token or an admin key. For local
  development, `--dev-no-auth` turns authentication off.
- **Breaking:** on the worker WebSocket the worker sends `ping` and the server answers with
  `pong`.
- **Breaking:** the base manifests scale workers on CPU and need no add-on. To keep scaling on
  queue depth, add `deploy/k8s/components/keda` and delete the HPA `conveyor-worker`. Pods open
  at most 10 database connections, and the maximums are 6 API pods and 10 workers.
- Completions that arrive together are written in one statement.
- The succeeded count in queue stats comes from counters instead of reading the jobs.
- Cancelling a dead job is allowed and takes it off the dead list. It was a `409`.
- A job reaches an idle WebSocket worker as soon as it is enqueued, not at the next poll.
- **Breaking:** an idempotency key reused for a different request returns `409` instead
  of the first job.
- **Breaking:** `/metrics` is served only on `--metrics-bind` (default `0.0.0.0:9090`),
  no longer on the API port.
- **Breaking:** days of the week in cron expressions use standard numbering (Sunday is
  0 or 7). `conveyor migrate` rewrites stored schedules and logs each one that changes.
- Workers lease jobs for `--lease-secs` (default 10) and renew the lease, instead of
  leasing for the whole `timeout_secs`. A crashed worker's jobs are retried in seconds.
- Dead jobs have their own retention, `--dead-retention-hours` (default 720, 0 keeps
  them forever). They are no longer purged with succeeded jobs.
- Workers claim only kinds they have a handler for. A job of an unknown kind waits with
  its attempts intact.
- List cursors hold a position, so they stay valid after the job is purged.
- Claims read each kind through its own part of the index, so a large backlog of kinds a
  worker cannot run no longer slows it down.
- Autoscaling counts `ready_jobs('<queue>')`, which leaves out paused jobs.
- Job ids are UUID v7.
- Invalid settings are reported by flag name at startup, before connecting.
- Rust 1.94 is required; sqlx is 0.9; `time` and a built-in evaluator replace `chrono`
  and the `cron` crate.

### Fixed

- All timestamps come from the database clock, including delays, cron ticks and the
  purge cutoff.
- A due cron tick is no longer lost when its schedule is saved again unchanged, and one
  failing schedule no longer stops the others.
- A handler stops when its attempt is abandoned, instead of running on without a lease.
- Heartbeats no longer block the timeout, and a worker that cannot renew its lease in
  time gives the job up.
- A WebSocket session gives up a job whose lease is lost and tells the worker to stop.
- NUL characters are rejected in payloads and idempotency keys and removed from handler
  errors, which PostgreSQL cannot store.
- Zero concurrency or claim batch is rejected at startup.
- Queue gauges and filtered job lists read from indexes instead of scanning the table.
- The reaper handles a bounded number of batches per tick, so a flood of expired leases
  cannot delay cron.

### Security

- Unregistered job kinds are labelled `unknown` in metrics, so clients cannot create
  unlimited time series.
- `time` updated past a denial-of-service advisory.
