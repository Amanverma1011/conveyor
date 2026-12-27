-- conveyor schema v9: one row per finished attempt.
--
-- Written in the same statement that ends the attempt, so a job and its history never
-- disagree. The attempt in progress is on the job row itself. `id` orders the rows:
-- requeueing a dead job starts its attempt numbers again at 1. Attempts finished by a
-- worker of an earlier release leave no row.

create table job_attempts (
    job_id      uuid        not null references jobs (id) on delete cascade,
    id          bigint      not null generated always as identity,
    attempt     integer     not null,
    worker      text,
    started_at  timestamptz,
    finished_at timestamptz not null default now(),
    outcome     text        not null
                check (outcome in ('succeeded', 'failed', 'expired', 'cancelled')),
    error       text,
    primary key (job_id, id)
);
