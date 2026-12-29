# Local setup

## Prerequisites

- Rust (stable, 1.94+): https://rustup.rs
- PostgreSQL 14+ (Docker, a local install, or a hosted database). CI tests on 18
- Node 22.18+ for the TypeScript SDK and its part of the tests. Without it those tests are
  skipped with a message; `CONVEYOR_REQUIRE_TS=1` makes them fail instead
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
(cd sdk/typescript && npm install && npm run typecheck && npm test)
```

## Run

```bash
cargo run -p conveyor -- serve --migrate --api-token dev-token   # API on :8080
cargo run -p conveyor -- work --queue default --metrics-bind 127.0.0.1:9091   # 9090 is taken by the API's metrics
```

Enqueue something (the demo handlers are `demo.noop`, `demo.sleep`, `demo.flaky`,
`demo.fail`):

```bash
curl -X POST localhost:8080/v1/jobs \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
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
  protocol/   message types shared by the server and the Rust client (no IO)
  core/       domain model, rules, JobStore trait (no IO)
  postgres/   JobStore on Postgres + migrations/
  runtime/    Worker and maintenance loops
  delivery/   jobs sent to HTTPS endpoints
  api/        Axum router
  client/     Rust SDK
  cli/        the `conveyor` binary (migrate | serve | keys | work | bench)
  e2e/        integration tests against real Postgres
xtask/        `cargo docker-build` and `cargo docker-push`
sdk/
  typescript/ TypeScript SDK
examples/     samples built on the TypeScript SDK
deploy/
  k8s/        Kustomize base, KEDA component, local and production overlays
  smoke-test.mts  checks a running deployment
  monitoring/ alert rules and dashboard queries
docs/         PRD, ARCHITECTURE, DECISIONS, SETUP, DEPLOY, USAGE, INTERVIEW
.github/      workflows, Renovate configuration, issue and pull request templates
```

## GitHub automation

CI, secret scanning and labelling need no setup. The rest is off until it is configured
in the repository settings (Secrets and variables → Actions). Never put a token in a file.

| Name | Kind | Used for |
|---|---|---|
| `BOT_TOKEN` | secret | Renovate and auto-merge. A fine-grained token for this repository with read and write access to Contents, Commit statuses, Issues, Pull requests and Workflows, and read access to Dependabot alerts |
| `ENABLE_AUTO_MERGE` | variable | `true` merges Renovate's minor and patch updates into `main` once every check passes. Off by default |
| `BOT_USERNAME` | variable | Login of the account that owns `BOT_TOKEN`; auto-merge accepts only its pull requests |
| `MAIL_SERVER`, `REPORT_EMAIL` | variables | SMTP host (TLS on port 465) and recipient of the weekly maintenance report |
| `MAIL_USERNAME`, `MAIL_PASSWORD` | secrets | SMTP login for the report. Without all four mail settings the report is only on the run's summary page |
| `ALERTS_TOKEN` | secret, optional | Fine-grained token with read access to Dependabot and secret scanning alerts, for the report |
| `GITLEAKS_LICENSE` | secret, optional | Needed only if the repository belongs to an organization |
| `ENABLE_CODEQL`, `ENABLE_DEPENDENCY_REVIEW` | variables | `true` runs them on a private repository, which needs GitHub Advanced Security. Public repositories always run them |
