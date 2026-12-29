-- conveyor schema v14: counted totals, delay of schedules, dashboard logins.
--
-- The backfill reads every succeeded job once, and writes to both tables wait until this
-- migration commits.

lock table jobs, job_attempts in share row exclusive mode;

-- How many attempts of each queue ended, by outcome, since this table exists. `purged`
-- counts succeeded jobs that were deleted, so succeeded minus purged is what is stored.
-- Each connection adds to one of eight slots, so workers rarely wait for the same row.
create table attempt_totals (
    queue   text     not null,
    outcome text     not null
            check (outcome in ('succeeded', 'failed', 'expired', 'cancelled', 'purged')),
    slot    smallint not null,
    n       bigint   not null,
    primary key (queue, outcome, slot)
) with (fillfactor = 50, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

insert into attempt_totals (queue, outcome, slot, n)
select queue, 'succeeded', 0, count(*) from jobs where state = 'succeeded' group by queue;

-- Triggers and not part of each statement, so that workers of the previous release count
-- too. Rows are taken in order: two transactions cannot wait for each other. The queue is
-- a subquery because a join could be planned as a scan of all jobs.
create function count_ended_attempts() returns trigger language plpgsql as $$
begin
    insert into attempt_totals as t (queue, outcome, slot, n)
    select e.queue, e.outcome, pg_backend_pid() % 8, count(*)
    from (select (select j.queue from jobs j where j.id = a.job_id) as queue, a.outcome
            from ended a) e
    group by e.queue, e.outcome
    order by e.queue, e.outcome
    on conflict (queue, outcome, slot) do update set n = t.n + excluded.n;
    return null;
end
$$;

create trigger job_attempts_totals after insert on job_attempts
    referencing new table as ended
    for each statement execute function count_ended_attempts();

create function count_purged_jobs() returns trigger language plpgsql as $$
begin
    insert into attempt_totals as t (queue, outcome, slot, n)
    select g.queue, 'purged', pg_backend_pid() % 8, count(*)
    from gone g where g.state = 'succeeded'
    group by g.queue
    order by g.queue
    on conflict (queue, outcome, slot) do update set n = t.n + excluded.n;
    return null;
end
$$;

create trigger jobs_purged_totals after delete on jobs
    referencing old table as gone
    for each statement execute function count_purged_jobs();

-- Cancelled jobs are counted here: a waiting job that is cancelled has no attempt.
create index if not exists jobs_cancelled_queue_idx on jobs (queue) where state = 'cancelled';

-- Listing the jobs of one kind, newest first. On a large table build it by hand first, as
-- described in 0003:
--   create index concurrently if not exists jobs_kind_created_idx on jobs (queue, kind, created_at desc, id desc);
create index if not exists jobs_kind_created_idx on jobs (queue, kind, created_at desc, id desc);

-- Each tick of a schedule waits a random time up to this.
alter table cron_schedules add column jitter_secs smallint not null default 0
    check (jitter_secs between 0 and 10);

-- Dashboard logins. The browser holds a random token; only its hash is here. A login with
-- the root token remembers the token's hash, so changing the root token ends it.
create table dashboard_sessions (
    token_hash text        primary key,
    key_id     uuid        references api_keys (id) on delete cascade,
    root_hash  text,
    expires_at timestamptz not null,
    check ((key_id is null) <> (root_hash is null))
);
