# Security

## Reporting a vulnerability

Report it privately through GitHub:
[Security → Report a vulnerability](https://github.com/Amanverma1011/conveyor/security/advisories/new).
Please do not open a public issue, discussion or pull request for it.

A useful report has:

- the affected route, file or setting, and the commit or image tag
- steps or a small proof of concept that reproduce it
- what an attacker gains
- a suggested fix, if you have one

The report stays private while it is confirmed and fixed. Once a fix is on `main` it is
published as an advisory, with credit to you unless you prefer otherwise.

## Supported versions

There is no release yet. Fixes go to the latest commit on `main` only.

## Scope

In scope: the code, the container image, the Kubernetes manifests and the workflows in
this repository.

Out of scope: vulnerabilities in PostgreSQL, Kubernetes or another dependency that
conveyor does not make worse (report those upstream), load tests that only exhaust
resources, and scanner output without a demonstrated impact.

Research in good faith is welcome. Test on your own installation, and do not touch other
people's data.

## Measures in place

**API**

- Authentication on every `/v1` route, WebSocket workers included. API keys have a role
  (`producer`, `worker`, `admin`), can be limited to queues, and can be revoked. Only the
  SHA-256 of a key's 256 random bits is stored. The root token is compared in constant
  time.
- `serve` refuses to start if no root token and no admin key exists. Only `--dev-no-auth`
  turns authentication off.
- Requests are rate limited per key, on each API replica. Requests without a valid key are
  not: limit those by address in front of the API.
- `/healthz` and `/readyz` need no key, for the kubelet.
- `/metrics` needs no key either, so it has its own port (`--metrics-bind`, 9090 by
  default), which the Kubernetes Service does not expose. Outside Kubernetes, bind it to
  an address that only Prometheus can reach.
- The API speaks plain HTTP. Terminate TLS in front of it.
- Input is validated before SQL: lengths, character sets, ranges, unknown fields, a
  256 KiB payload cap, and a request body limit of 512 KiB (8 MiB for
  `POST /v1/jobs/batch`). All SQL uses bound parameters.
- The lease token (the fencing secret) is never returned by the API or sent to a
  WebSocket worker.
- Database errors are logged, never returned to clients.

**Dashboard**

- Needs an admin key. The browser gets a random session token, never the key; the cookie is
  `HttpOnly`, `Secure` and `SameSite=Strict`, and only the token's hash is stored.
- Job data is escaped by the templates. The content security policy allows no inline script and
  nothing from other hosts, and other sites cannot frame it.
- Forms and WebSockets from another origin are refused.

**HTTP delivery**

- Jobs go only to endpoints from the worker's configuration, over HTTPS, to public addresses.
  Names are checked after resolving, and redirects and proxies are not used.
- Requests are signed with HMAC-SHA256 and a timestamp.

**Containers**

- Distroless image, non-root UID 65532, read-only root filesystem, all capabilities
  dropped, `restricted` Pod Security.

**Code and supply chain**

- `unsafe_code = "forbid"` in the workspace.
- `cargo deny`: RustSec advisories, licenses and sources.
- CodeQL on the Rust and TypeScript code and the workflows, gitleaks on every push to `main` and pull
  request, and a review of new dependencies. CodeQL and the dependency review are
  skipped while the repository is private, unless they are enabled there.
- Renovate opens dependency updates once its token is configured.
- Actions are pinned to commits, except in `release.yml`.
