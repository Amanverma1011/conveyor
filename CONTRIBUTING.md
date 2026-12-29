# Contributing to conveyor

Bug reports, focused fixes, tests and documentation changes are welcome.

Before writing code, read [AGENTS.md](AGENTS.md) for the rules every change must keep
and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for where things live. Report security
problems privately, as described in [SECURITY.md](SECURITY.md), never in an issue.
Everyone taking part follows the [code of conduct](CODE_OF_CONDUCT.md).

## Before you start

- **Bug:** search the existing issues, then open a
  [bug report](https://github.com/Amanverma1011/conveyor/issues/new?template=bug_report.yml).
- **Feature or larger refactor:** open a
  [feature request](https://github.com/Amanverma1011/conveyor/issues/new?template=feature_request.yml)
  first, so the scope is agreed before you spend time. The non-goals are in
  [docs/PRD.md](docs/PRD.md#non-goals).
- **Small fix** (typo, broken link, isolated bug with a test): go straight to a pull request.

## Set up

You need Rust 1.94 or newer and PostgreSQL. With Docker for the database:

```bash
git clone https://github.com/<your-account>/conveyor && cd conveyor
docker compose up -d postgres
export TEST_DATABASE_URL=postgres://conveyor:conveyor@localhost:5432/conveyor
cargo test --workspace
```

[docs/SETUP.md](docs/SETUP.md) covers Windows, a Postgres without Docker, and running
the API and a worker.

## Make a change

1. Branch from `main`, one logical change per branch. Prefixes in use: `build/` for
   features, `fix/`, `docs/`, `chore/`.
2. Add a test that fails without your change. Concurrency and SQL are tested against a
   real Postgres in `crates/e2e`; pure rules are unit-tested next to the code.
3. Run the checks:

   ```bash
   cargo fmt --all --check
   cargo clippy --workspace --all-targets -- -D warnings
   TEST_DATABASE_URL=... cargo test --workspace
   cargo deny check
   ```

4. If a claim, complete or reap query changed, run `conveyor bench` too and put the
   numbers in the pull request.
5. Update `docs/`, `.env.example` and [CHANGELOG.md](CHANGELOG.md) in the same pull
   request when behaviour changes.

## Commits

Small and focused, `area: what it does` in the present tense, for example:

```text
worker: drain in-flight jobs on SIGTERM
postgres: serve queue gauges and filtered listing from indexes
docs: aggregate queue gauges with max by queue
```

The area is a crate (`core`, `postgres`, `runtime`, `api`, `cli`, `e2e`) or `docs`,
`ci`, `build`, `deps`, `docker`, `examples`, `repo`. Say why in the body when the diff
does not show it.

## Pull requests

Target `main` and fill in the template. These checks run:

| Check | What it does |
|---|---|
| `ci` | Formatting, clippy, tests on PostgreSQL 18 and 19, a small benchmark, `cargo deny`, Kubernetes manifest validation, image build, deployment to a kind cluster with a smoke test |
| `codeql` | Static analysis of the Rust code and the workflows |
| `secret-scan` | gitleaks over the commits |
| `dependency-review` | New dependencies with high or critical vulnerabilities, or a license outside the allowed list |
| `labeler` | Adds labels from the changed paths |

Fix a failing check at its cause. Do not delete a test, skip it or add an `allow`
without a reason in the code. You are responsible for every line you submit, whatever
tool wrote it: you should be able to explain it.
