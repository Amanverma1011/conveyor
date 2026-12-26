-- conveyor schema v8: ready jobs by age, whatever their priority.
--
-- Serves the share of each claim reserved for the oldest jobs. CREATE INDEX blocks
-- writes to jobs while it builds; the index is partial on waiting jobs, so that is
-- short unless the backlog is huge.

create index jobs_oldest_idx on jobs (queue, run_at, id)
    where state = 'available';
