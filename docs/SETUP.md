# Local setup

## Prerequisites

- Rust (stable, 1.94+): https://rustup.rs
- PostgreSQL 14+ (any of: Docker, a local install, or a free Neon/Supabase database)
- Optional: Docker (for `docker compose`), `kind` + `kubectl` (for Kubernetes)

On Windows the MSVC build tools are required by Rust (the rustup installer offers them).

## Database

With Docker:

```bash
docker compose up -d postgres
export DATABASE_URL=postgres://conveyor:conveyor@localhost:5432/conveyor
export TEST_DATABASE_URL=$DATABASE_URL
```

With an existing Postgres, create a database and point both variables at it.
PowerShell:

```powershell
$env:DATABASE_URL = "postgres://USER:PASSWORD@localhost:5432/conveyor"
$env:TEST_DATABASE_URL = $env:DATABASE_URL
```

Tests isolate themselves with a random queue name each, so they can share a database
with your local runs and run in parallel.

## Build, lint, test

```bash
cargo build
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                 # needs TEST_DATABASE_URL
cargo deny check                       # cargo install cargo-deny
```

## Run

```bash
cargo run -p conveyor -- serve --migrate        # API on :8080 (no token set = no auth, dev only)
cargo run -p conveyor -- work --queue default --metrics-bind 127.0.0.1:9091   # 9090 is taken by the API's metrics
```

Enqueue something (the demo handlers are `demo.noop`, `demo.sleep`, `demo.flaky`,
`demo.fail`):

```bash
curl -X POST localhost:8080/v1/jobs -H 'content-type: application/json' \
  -d '{"queue":"default","kind":"demo.flaky","payload":{"fail_rate":0.7,"ms":50},"max_attempts":4}'
```

Watch it retry in the worker log, then `GET /v1/jobs/{id}`.

## Container image

```bash
cargo docker-build                                   # conveyor:<commit> and conveyor:latest
cargo docker-push --image ghcr.io/OWNER/conveyor     # build, then push both tags
```

Both are cargo aliases (`.cargo/config.toml`) for the `xtask` crate, so they work
on Windows without make. They need Docker.

## Benchmark

```bash
cargo run --release -p conveyor -- --db-max-connections 40 bench \
  --jobs 50000 --workers 4 --concurrency 32 --latency-jobs 2000 --rate 200
```

Prints a markdown table. The benchmark fails if any job ran more than once.

## Repository layout

```
crates/
  core/       domain model, rules, JobStore trait (no IO)
  postgres/   JobStore on Postgres + migrations/
  runtime/    Worker and maintenance loops
  api/        Axum router
  cli/        the `conveyor` binary (migrate | serve | work | bench)
  e2e/        integration tests against real Postgres
deploy/k8s/   Kustomize base + local overlay (kind)
docs/         PRD, ARCHITECTURE, DECISIONS, SETUP, DEPLOY, USAGE, INTERVIEW
```
