# Security

## Reporting

Please report vulnerabilities privately through GitHub's "Report a vulnerability"
(Security tab), not in a public issue.

## Measures in place

- Bearer-token auth on `/v1`, compared in constant time. Probes and metrics are open
  for the kubelet and Prometheus; expose them only inside the cluster.
- Input validated before SQL (lengths, character sets, ranges, 256 KiB payload cap,
  512 KiB body limit); all SQL uses bound parameters.
- The lease token (the fencing secret) is never returned by the API.
- Database errors are logged, never returned to clients.
- Containers: distroless, non-root UID 65532, read-only root filesystem, all
  capabilities dropped, `restricted` Pod Security.
- CI: cargo-deny (RustSec advisories, licenses, sources), CodeQL, gitleaks,
  Dependabot.
