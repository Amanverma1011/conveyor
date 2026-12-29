# Deployment

## Local Kubernetes (kind)

Needs Docker, [kind](https://kind.sigs.k8s.io) and kubectl.

```bash
kind create cluster --name conveyor
# KEDA, for queue-depth autoscaling of workers
kubectl apply --server-side -f https://github.com/kedacore/keda/releases/latest/download/keda.yaml

docker build -t conveyor:dev .
kind load docker-image conveyor:dev --name conveyor
kubectl apply -k deploy/k8s/overlays/local
kubectl -n conveyor rollout status deploy/conveyor-api

kubectl -n conveyor port-forward svc/conveyor-api 8080:80
```

(`make kind-up deploy-local` does the same.)

### Watch it autoscale

```bash
# 2,000 jobs that each take 200 ms: about 10 workers worth at 200 per worker
for i in $(seq 1 2000); do
  curl -s -X POST localhost:8080/v1/jobs -H 'authorization: Bearer local-dev-token' \
    -H 'content-type: application/json' \
    -d '{"queue":"default","kind":"demo.sleep","payload":{"ms":200}}' > /dev/null
done
kubectl -n conveyor get hpa,pods -w
```

KEDA targets 200 ready jobs per worker (paused jobs do not count), so a backlog grows the worker deployment
within one or two polling intervals (10 s), and it shrinks again after the
2-minute cooldown.

### Watch it survive a crash

```bash
kubectl -n conveyor delete pod -l app.kubernetes.io/name=conveyor-worker --grace-period=0 --force
```

Jobs those pods were running stay `running` until their lease expires
(10 s by default, whatever the job's `timeout_secs`), then the reaper retries them on the remaining pods. Nothing is lost;
`GET /v1/queues/default/stats` shows the count settle.

## Production checklist

| Item | How |
|---|---|
| Postgres | A managed service or your own, with backups and a standby. Point `DATABASE_URL` at the primary; claims need writes |
| Connection budget | `CONVEYOR_DB_MAX_CONNECTIONS` × (API replicas + worker replicas) must fit `max_connections`. Above ~200 total, put PgBouncer (transaction mode) in front. LISTEN needs a session connection, so give workers a direct connection or a session-mode pool |
| Secrets | `conveyor-secrets` (DATABASE_URL, CONVEYOR_API_TOKEN) from External Secrets / Sealed Secrets / CSI driver, never committed |
| Image | Pushing a `v*` tag makes `release.yml` publish the image to GHCR with SBOM and provenance. Pin that version, not `latest`. No version has been released yet, so build your own until then (`cargo docker-push`) |
| API keys | Create one key per service with the role and queues it needs ([USAGE](USAGE.md#api-keys)); keep the root token for that. Limit unauthenticated requests by address at the ingress |
| Dashboard | Served at `/ui` by the API, needs an admin key and HTTPS. Block the path at the ingress if it should not be public |
| Ingress | TLS-terminating Ingress or Gateway in front of `svc/conveyor-api`; the API speaks plain HTTP inside the cluster. WebSocket workers (`/v1/workers/connect`) need an ingress that passes the `Upgrade` header and an idle timeout above the 1 s ping interval (most default to 60 s). No sticky sessions are needed: a worker's session lives on whichever pod it reached |
| `/metrics` | Served on port 9090 (`CONVEYOR_METRICS_BIND`), which the Service does not expose, so no ingress can reach it |
| Metrics | Scrape annotations are on the pods. Alert rules are in [`deploy/monitoring/alerts.yaml`](../deploy/monitoring/alerts.yaml), dashboard queries next to it. Every API replica exports the same queue gauges, so aggregate them with `max by (queue)`, never `sum` |
| Retention | `CONVEYOR_RETENTION_HOURS` (default 7 days) bounds table size by deleting succeeded and cancelled jobs. Dead jobs are kept 30 days (`CONVEYOR_DEAD_RETENTION_HOURS`; 0 keeps them forever) |
| Migrations | Expand/contract only (old and new pods overlap during rollout). See DECISIONS ADR-012. Workers of the release before pauses and limits ignore both until they are replaced, so set them after the rollout |
| Graceful shutdown | Keep `CONVEYOR_SHUTDOWN_GRACE_SECS` below the worker's `terminationGracePeriodSeconds` (35 s). API pods send `drain` to WebSocket workers and wait up to 20 s, so their grace period is 35 s too |

## Configuration

All settings are flags with environment-variable equivalents; see
[USAGE.md](USAGE.md#configuration).
