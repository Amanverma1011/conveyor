# Deployment

## Manifests

Everything is in [`deploy/k8s`](../deploy/k8s), built with Kustomize (`kubectl apply -k`).

| Folder | What it is |
|---|---|
| `base` | API and workers, each with a CPU autoscaler and a disruption budget. Needs no add-on, only a metrics server for the autoscalers |
| `components/keda` | Replaces the CPU autoscaler of the workers with KEDA, which looks at queue depth |
| `overlays/local` | `base` with a throwaway Postgres and a development token, for kind |
| `overlays/local-keda` | `overlays/local` with `components/keda` |
| `overlays/production` | Starting point for a real cluster: namespace, image, Ingress or Gateway route |

## Local Kubernetes (kind)

Needs Docker, [kind](https://kind.sigs.k8s.io) and kubectl.

```bash
kind create cluster --name conveyor
docker build -t conveyor:dev .
kind load docker-image conveyor:dev --name conveyor
kubectl apply -k deploy/k8s/overlays/local
kubectl -n conveyor rollout status deploy/conveyor-api

kubectl -n conveyor port-forward svc/conveyor-api 8080:80
```

(`make kind-up deploy-local` does the same, without the port-forward.) The API then answers on
`localhost:8080` with the token `local-dev-token`; the dashboard is at `/ui`. kind has no
metrics server, so the CPU autoscalers show `<unknown>` and the replicas stay as they are.

### Check the deployment

[`deploy/smoke-test.mts`](../deploy/smoke-test.mts) checks a running conveyor from the outside.
It needs Node 24 and a root token or admin key:

```bash
CONVEYOR_URL=http://localhost:8080 CONVEYOR_API_KEY=local-dev-token node deploy/smoke-test.mts
```

It runs jobs, sets a rate limit that two workers must share, and retries a dead job through the
dashboard. With `CONVEYOR_NAMESPACE=conveyor` it also kills a worker with a job in hand and
replaces every API pod while a WebSocket worker is connected, so use that on a test cluster only.
A port-forward ends with its pod: for that part, give it an address that stays, such as a
NodePort. The `cluster` job in [`ci.yml`](../.github/workflows/ci.yml) does this on kind.

### Scale workers on queue depth

Workers mostly wait, so CPU says little about how many are needed (DECISIONS ADR-008).
[KEDA](https://keda.sh) asks the database instead:

```bash
kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.21.2/keda-2.21.2.yaml
kubectl -n conveyor delete hpa conveyor-worker      # KEDA creates its own
kubectl apply -k deploy/k8s/overlays/local-keda

# 2,000 jobs of 20 s
kubectl -n conveyor exec postgres-0 -- psql -U conveyor -c \
  "insert into jobs (id, queue, kind, payload)
   select gen_random_uuid(), 'default', 'demo.sleep', '{\"ms\": 20000}' from generate_series(1, 2000)"
kubectl -n conveyor get hpa,pods -w
```

KEDA aims at 200 ready jobs per worker, up to 10 workers; paused jobs do not count. It looks
every 10 s and takes workers away slowly. The component watches the queue `default`: for
another queue, change the name in its query.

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
| Connection budget | See [below](#connection-budget) |
| Secrets | `conveyor-secrets` (DATABASE_URL, CONVEYOR_API_TOKEN) from External Secrets / Sealed Secrets / CSI driver, never committed |
| Image | Pushing a `v*` tag makes `release.yml` publish the image to GHCR with SBOM and provenance. Pin that version, not `latest`. No version has been released yet, so build your own until then (`cargo docker-push`) |
| API keys | Create one key per service with the role and queues it needs ([USAGE](USAGE.md#api-keys)); keep the root token for that. Limit unauthenticated requests by address at the ingress |
| Dashboard | Served at `/ui` by the API, needs an admin key and HTTPS. Block the path at the ingress if it should not be public |
| Ingress | TLS ends at an Ingress or Gateway in front of `svc/conveyor-api`; the API speaks plain HTTP inside the cluster. `overlays/production` has an example of each: `gateway.yaml` for any Gateway API controller, `ingress.yaml` for ingress-nginx, which was retired in March 2026. Paths with WebSockets (`/v1/workers/connect`, `/ui/live`) must not have a time limit for the whole request. No sticky sessions are needed: a worker's session lives on whichever pod it reached |
| `/metrics` | Served on port 9090 (`CONVEYOR_METRICS_BIND`), which the Service does not expose, so no ingress can reach it |
| Metrics | Scrape annotations are on the pods. Alert rules are in [`deploy/monitoring/alerts.yaml`](../deploy/monitoring/alerts.yaml), dashboard queries next to it. Every API replica exports the same queue gauges, so aggregate them with `max by (queue)`, never `sum` |
| Retention | `CONVEYOR_RETENTION_HOURS` (default 7 days) bounds table size by deleting succeeded and cancelled jobs. Dead jobs are kept 30 days (`CONVEYOR_DEAD_RETENTION_HOURS`; 0 keeps them forever) |
| Migrations | Expand/contract only (old and new pods overlap during rollout). See DECISIONS ADR-012. Workers of the release before pauses and limits ignore both until they are replaced, so set them after the rollout |
| Graceful shutdown | Keep `CONVEYOR_SHUTDOWN_GRACE_SECS` below the worker's `terminationGracePeriodSeconds` (35 s). API pods send `drain` to WebSocket workers and wait up to 20 s, so their grace period is 35 s too |

### Connection budget

Every API and worker pod opens up to `CONVEYOR_DB_MAX_CONNECTIONS` connections, 10 in the
manifests. With the autoscalers at their maximum:

| | Pods | During a rollout | Connections |
|---|---|---|---|
| API | 6 | 7 | 70 |
| Workers | 10 | 13 | 130 |
| Together | | | 200 |

Postgres must allow more than that, plus some for migrations and for you; its default
`max_connections` is 100. Raise it, or lower the autoscalers' `maxReplicas`.

A pooler between conveyor and Postgres must give each client a connection of its own (session
mode in PgBouncer). Every process keeps one connection for `LISTEN`, and settings are made when
a connection opens. Transaction mode breaks both.

## Configuration

All settings are flags with environment-variable equivalents; see
[USAGE.md](USAGE.md#configuration).
