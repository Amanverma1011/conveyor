-- conveyor schema v1.
--
-- One table holds every job. The hot path (claim) touches only rows in state
-- 'available', so it is served by a small partial index; finished rows do not slow
-- it down no matter how many accumulate before the purge runs.

create table jobs (
    id               uuid        primary key,
    queue            text        not null,
    kind             text        not null,
    payload          jsonb       not null default '{}'::jsonb,
    state            text        not null default 'available'
                     check (state in ('available', 'running', 'succeeded', 'dead', 'cancelled')),
    priority         smallint    not null default 0 check (priority between -100 and 100),
    attempt          integer     not null default 0 check (attempt >= 0),
    max_attempts     integer     not null default 5 check (max_attempts between 1 and 100),
    run_at           timestamptz not null default now(),
    timeout_secs     integer     not null default 300 check (timeout_secs between 1 and 86400),
    idempotency_key  text,
    lease_token      uuid,
    lease_expires_at timestamptz,
    locked_by        text,
    last_error       text,
    created_at       timestamptz not null default now(),
    started_at       timestamptz,
    finished_at      timestamptz,

    -- A running job always has a lease; nothing else does.
    constraint running_has_lease check (
        (state = 'running') = (lease_token is not null and lease_expires_at is not null)
    )
);

-- Claim path: "next ready jobs in this queue by priority, then age".
create index jobs_claim_idx on jobs (queue, priority desc, run_at, id)
    where state = 'available';

-- Reaper path: running jobs ordered by lease expiry.
create index jobs_lease_idx on jobs (lease_expires_at)
    where state = 'running';

-- Idempotent enqueue: one job per (queue, key). Partial, so jobs without a key
-- cost nothing here.
create unique index jobs_idempotency_idx on jobs (queue, idempotency_key)
    where idempotency_key is not null;

-- Purge path and the admin listing.
create index jobs_finished_idx on jobs (finished_at)
    where state in ('succeeded', 'dead', 'cancelled');
create index jobs_created_idx on jobs (created_at desc, id desc);

-- High churn table: vacuum it more eagerly than the default 20% threshold.
alter table jobs set (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

create table cron_schedules (
    name             text        primary key,
    queue            text        not null,
    kind             text        not null,
    payload          jsonb       not null default '{}'::jsonb,
    cron             text        not null,
    enabled          boolean     not null default true,
    next_run_at      timestamptz not null,
    last_enqueued_at timestamptz,
    created_at       timestamptz not null default now(),
    updated_at       timestamptz not null default now()
);

create index cron_due_idx on cron_schedules (next_run_at) where enabled;
