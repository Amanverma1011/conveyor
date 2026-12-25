-- conveyor schema v2: keep the cron expression as the client wrote it.
--
-- `cron` keeps holding the normalized 6-field form that the scheduler evaluates, so
-- a replica on the previous release reads the same column with the same meaning.
-- `cron_source` is the client's expression in standard cron numbering (Sunday = 0).
--
-- Rows written before this migration have `cron_source` null. Their `cron` was
-- normalized by a release that passed the day-of-week field through unchanged, so
-- it is evaluated with the old numbering (Sunday = 1). They keep firing exactly as
-- before; re-saving the schedule rewrites them with standard numbering. Rows whose
-- day of week was restricted are the ones whose meaning differs:
--   select name, cron from cron_schedules
--   where cron_source is null and split_part(cron, ' ', 6) <> '*';

alter table cron_schedules add column cron_source text;
