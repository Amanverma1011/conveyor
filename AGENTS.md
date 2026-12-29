# Instructions for coding agents working on this repository

## Ground rules

- Keep the layering: `protocol` and `core` have no IO and no async runtime; `runtime` and `api` depend
  only on `core` (never on `sqlx`); SQL lives only in `crates/postgres`.
- Every worker write (`heartbeat`, `complete`, `fail`, `finish_cancelled`) must stay
  conditional on `lease_token` and `state = 'running'`. Removing that condition breaks
  fencing.
- Time comes from Postgres `now()`. Pass durations from Rust, not timestamps.
- Schema changes are new files in `crates/postgres/migrations/`, never edits to
  applied ones, and must be backward compatible with the previous release.
- Validate input in `core` (`NewJob::validate`, `NewCronSchedule::validate`) before
  it reaches SQL. API DTOs keep `deny_unknown_fields`. Never serialize the lease token,
  and never send it to a WebSocket worker.
- Start every multiline SQL statement with a `--sql name` line, so slow-query logs name
  it.
- One plan must fit all values of a statement (the pool forces generic plans). Write a
  value a partial index depends on as a literal, not a parameter.
- A new way to end an attempt records it with `record_attempt!`. A query over waiting jobs
  that claims use needs `not parked`.
- Never use `|safe` on job data in a template. New dashboard pages must fit 320 pixels.
- `unsafe` is forbidden and `clippy::pedantic` warnings are errors. An `allow` needs a
  one-line reason.

## Where things are

| Path | What |
|---|---|
| `crates/protocol` | Message types and limits shared by the server and the Rust client |
| `crates/client`, `sdk/typescript` | The SDKs. They behave the same: a change to one goes into the other and into `crates/e2e/tests/conformance.rs` |
| `crates/delivery` | Jobs sent to HTTPS endpoints |
| `crates/core` | Domain model, validation, retry policy, cron, the `JobStore` trait |
| `crates/postgres` | All SQL, and the migrations |
| `crates/runtime` | Worker loop, one attempt's logic, maintenance loop |
| `crates/api` | Routes, DTOs, WebSocket worker sessions (`src/ws`), the dashboard (`src/ui`, `templates`, `assets`) |
| `crates/cli` | The `conveyor` binary: settings, wiring, benchmark |
| `crates/e2e` | Integration tests against a real Postgres; helpers in `src` |
| `xtask` | `cargo docker-build` and `cargo docker-push` |
| `examples` | Samples built on the TypeScript SDK. The Rust ones are in `crates/client/examples` |
| `deploy` | Kubernetes manifests, smoke test for a deployment, alert rules |
| `docs/DECISIONS.md` | Why things are the way they are. Read the ADR before changing its subject |

## Before you say you're done

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
(cd sdk/typescript && npm ci && npm run typecheck && npm test)
TEST_DATABASE_URL=... CONVEYOR_REQUIRE_TS=1 cargo test --workspace
cargo deny check
```

If you change a claim/complete/reap query, also run the benchmark (it fails on any
duplicate execution) and update the numbers in README and DECISIONS only with values
you measured.

## Docs

- Document only what is built. Every claim comes from the code, the configuration, the
  git history or a measurement.
- Behaviour changes update `docs/`, `.env.example` and `CHANGELOG.md` in the same pull
  request. A new design choice gets an ADR in `docs/DECISIONS.md`.
- Do not name companies, clients or internal systems in code, docs or commits.

## Commits

Small and focused, present tense: `worker: drain in-flight jobs on SIGTERM`.
The body says why when the diff does not. Never commit secrets or `.env` files, and add
no co-author or tool-attribution lines. Work on a branch and open a pull request; never
push to `main` or force-push a shared branch.

## Workflows

Actions are pinned to a commit SHA with the version in a comment. Each job asks only for
the permissions it uses. Tokens come from repository secrets, never from a file.
