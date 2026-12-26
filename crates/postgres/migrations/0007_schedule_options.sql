-- conveyor schema v7: job options and timezones for schedules.
--
-- A replica of an earlier release evaluates every schedule in UTC with default job
-- options, so set these only after the rollout has finished.

alter table cron_schedules
    add column timezone     text     not null default 'UTC',
    add column priority     smallint not null default 0 check (priority between -100 and 100),
    add column max_attempts integer  not null default 5 check (max_attempts between 1 and 100),
    add column timeout_secs integer  not null default 300 check (timeout_secs between 1 and 86400);
