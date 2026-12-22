# Instructions for coding agents working on this repository

## Ground rules

- Keep the layering: `core` has no IO and no async runtime; `runtime` and `api` depend
  only on `core` (never on `sqlx`); SQL lives only in `crates/postgres`.
- Every worker write (heartbeat, complete, fail) must stay conditional on
  `lease_token` and `state = 'running'`. Removing that condition breaks fencing.
- Time comes from Postgres `now()`. Pass durations from Rust, not timestamps.
- Schema changes are new files in `crates/postgres/migrations/`, never edits to
  applied ones, and must be backward compatible with the previous release.
- Validate input in `core` (`NewJob::validate`, `NewCronSchedule::validate`) before
  it reaches SQL. API DTOs keep `deny_unknown_fields`. Never serialize the lease token.

## Before you say you're done

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
TEST_DATABASE_URL=... cargo test --workspace
cargo deny check
```

If you change a claim/complete/reap query, also run the benchmark (it fails on any
duplicate execution) and update the numbers in README and DECISIONS only with values
you measured.

## Commits

Small and focused, present tense: `worker: drain in-flight jobs on SIGTERM`.
Never commit secrets or `.env` files.
