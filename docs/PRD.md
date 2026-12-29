# Product requirements

## Problem

Backend services do work that should not happen inside the user's request: sending
email, charging a card, calling a slow partner API, rendering a PDF, running a nightly
report. That work must happen eventually, survive crashes and deploys, be retried
when a dependency is down, and not be done twice by accident.

Teams usually add a broker (Redis + Sidekiq, RabbitMQ + Celery). That adds a
second stateful system and a consistency problem: the app writes the order to
Postgres and then publishes "send receipt" to the broker. If the process dies
between the two, the receipt is lost; if it publishes first and the write rolls
back, a receipt goes out for an order that does not exist.

## Users

| User | Needs |
|---|---|
| Application developer | Enqueue a job in one call, ideally in the same DB transaction as the business write; write a handler as a plain async function |
| On-call engineer | See queue depth, lag, failures and dead jobs; retry or cancel a job; trust that a crash does not lose work |
| Platform engineer | Stateless processes on Kubernetes, scale workers on backlog, zero-downtime deploys, no extra stateful system |

## Functional requirements

1. Enqueue a job with queue, kind, JSON payload, priority, max attempts, timeout and
   an optional start time (`run_at` or `delay_secs`), one at a time or up to 500 in
   one all-or-nothing batch.
2. Optional idempotency key per queue: repeating an enqueue returns the first job, and
   a key reused for a different request is refused.
3. Workers claim ready jobs by priority, then age, and run them with bounded
   concurrency. A share of each claim (10% by default) goes to the oldest jobs whatever
   their priority.
4. Handler errors are retryable or permanent. Retryable errors are retried with
   exponential backoff and jitter until `max_attempts`; then the job is dead.
5. Jobs of crashed or stuck workers are retried after their lease expires.
6. Cancel a waiting or running job; requeue a dead job.
7. Recurring jobs from cron expressions in a chosen timezone, firing once per tick
   across all replicas, with an optional random delay.
8. Queue stats: ready, scheduled, running, succeeded, dead, cancelled, lag.
9. Succeeded and cancelled jobs are purged after a retention period. Dead jobs are
   kept 30 days by default, or until an operator acts if that retention is set to 0.
10. Workers in any language connect over a WebSocket, with the same fencing as Rust
    workers.
11. Jobs whose kind no live worker can run are visible in the metrics.
12. Every attempt is kept with its worker, times, outcome and error, and purged with its
    job.
13. Jobs can share a group (a tenant, a campaign) that is listed, counted, cancelled,
    retried and paused as one.
14. An operator can pause a queue, a kind or a group, and limit a kind's rate and
    concurrency over all workers, without a restart.
15. Clients use API keys with a role, optionally limited to queues and to a request rate,
    that can be revoked at any time.
16. SDKs for Rust and TypeScript that retry, reconnect and drain in the same way.
17. Jobs can be delivered over HTTPS to code that cannot keep a connection open.
18. A dashboard shows queues, jobs, attempts, workers and schedules live, and lets an operator
    retry, cancel, pause, resume and run them.

## Non-functional requirements

| Requirement | Target | Measured |
|---|---|---|
| Pickup latency on an idle worker | p99 < 10 ms | p99 3.7–4.9 ms at 200 jobs/s |
| Throughput on a single Postgres | > 5,000 jobs/s | 10,400–11,500 jobs/s (4 workers, laptop); not measured again since: ADR-020 and ADR-023 each cost about 15% |
| Duplicate execution without a crash | 0 | 0 across all benchmark and test runs |
| Lost jobs on worker crash or deploy | 0 | covered by fencing, reaper and drain tests |
| API and workers | stateless, horizontally scalable | yes; HPA, or KEDA on queue depth for workers |
| Security | auth on the API, no secret in responses or logs, non-root containers | API keys with roles and queue limits, stored as hashes; lease token never serialized, distroless non-root |

## Non-goals

- **Exactly-once execution.** Impossible when the handler has side effects outside
  the database; see DECISIONS ADR-001. Handlers must be idempotent.
- **Workflows / DAGs.** Jobs are independent; chaining is done by
  enqueuing the next job from a handler.
- **Multi-region.** One Postgres primary is the source of truth.
- **More than ~20k jobs/s.** Past that, a log-based system (Kafka) fits better. ADR-007
  lists how far Postgres can be pushed first.
