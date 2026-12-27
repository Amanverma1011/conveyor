## What and why

<!-- What changes, and the problem it solves. Link the issue if there is one. -->

## How it was checked

- [ ] `cargo fmt --all --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `TEST_DATABASE_URL=... cargo test --workspace`
- [ ] `cargo deny check`
- [ ] Claim, complete or reap query changed: `conveyor bench` run, numbers below

## Invariants

- [ ] Every worker write is still conditional on `lease_token` and `state = 'running'`
- [ ] Time still comes from Postgres `now()`; only durations are sent from Rust
- [ ] Schema changes are new migrations, backward compatible with the previous release
- [ ] The lease token is not serialized to any client
- [ ] Docs (README, `docs/`) updated where behaviour changed
