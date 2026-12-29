# Dashboard queries

`alerts.yaml` has the alerting rules. These are the queries behind a useful
dashboard. Queue gauges use `max by (queue)`, because every API replica exports the
same value; counters use `sum`, because each process counts its own jobs.

| Panel | Query |
|---|---|
| Ready jobs | `max by (queue) (conveyor_queue_ready)` |
| Lag (oldest ready job) | `max by (queue) (conveyor_queue_lag_seconds)` |
| Running, scheduled, dead | `max by (queue) (conveyor_queue_running)`, and the same for `_scheduled` and `_dead` |
| Held back by a pause | `max by (queue) (conveyor_queue_paused)` |
| Ready jobs with no worker | `max by (queue) (conveyor_queue_unclaimed)` |
| Throughput by outcome | `sum by (queue, outcome) (rate(conveyor_jobs_total[5m]))` |
| Failure ratio | `sum by (queue) (rate(conveyor_jobs_total{outcome=~"retried\|dead"}[5m])) / sum by (queue) (rate(conveyor_jobs_total[5m]))` |
| Handler time, p95 | `histogram_quantile(0.95, sum by (le, kind) (rate(conveyor_job_duration_seconds_bucket[5m])))` |
| Wait before start, p95 | `histogram_quantile(0.95, sum by (le, queue) (rate(conveyor_job_wait_seconds_bucket[5m])))` |
