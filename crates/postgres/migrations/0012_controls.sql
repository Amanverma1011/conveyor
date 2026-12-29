-- conveyor schema v12: pausing, and rate and concurrency limits per kind.
--
-- A claim reads both tables itself, so a change holds for every claim that starts after
-- it commits. Workers of the previous release ignore them until they are replaced.

-- A row means paused: the whole queue, one kind or one group.
create table pauses (
    queue     text        not null,
    scope     text        not null check (scope in ('queue', 'kind', 'group')),
    name      text        not null,
    paused_at timestamptz not null default now(),
    primary key (queue, scope, name),
    check ((scope = 'queue') = (name = ''))
);

-- `tokens` as of `refilled_at`: a token bucket that starts full. A claim of a limited
-- kind locks its row, so the limits hold however many workers claim at once.
create table kind_limits (
    queue        text        not null,
    kind         text        not null,
    rate_per_sec float8      check (rate_per_sec > 0),
    burst        integer     check (burst >= 1),
    max_running  integer     check (max_running >= 1),
    tokens       float8      not null default 0,
    refilled_at  timestamptz not null default now(),
    updated_at   timestamptz not null default now(),
    primary key (queue, kind),
    check ((rate_per_sec is null) = (burst is null)),
    check (rate_per_sec is not null or max_running is not null)
);

-- Jobs of one queue that could run now: what autoscaling and the backlog gauges count.
-- Paused jobs are not in it, because more workers would not run them. A function and not
-- a view, so that the pauses are read once per call instead of once per job.
create function ready_jobs(of_queue text)
returns table (id uuid, kind text, group_key text, priority smallint, run_at timestamptz)
language sql stable as $$
    select j.id, j.kind, j.group_key, j.priority, j.run_at
    from jobs j
    where j.queue = of_queue and j.state = 'available' and not j.parked and j.run_at <= now()
      and not exists (select 1 from pauses p where p.queue = of_queue and p.scope = 'queue')
      and j.kind <> all (array(
          select p.name from pauses p where p.queue = of_queue and p.scope = 'kind'))
      and (j.group_key is null or j.group_key <> all (array(
          select p.name from pauses p where p.queue = of_queue and p.scope = 'group')))
$$;
