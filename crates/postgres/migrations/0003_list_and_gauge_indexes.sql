-- conveyor schema v3: indexes for filtered listing and the queue gauges.
--
-- CREATE INDEX (not CONCURRENTLY) blocks writes to jobs while it builds. That is
-- fine on a small table. On a large one, build them by hand first with the same
-- names, then deploy; these statements become no-ops:
--   create index concurrently if not exists jobs_state_created_idx on jobs (state, created_at desc, id desc);
--   create index concurrently if not exists jobs_queue_created_idx on jobs (queue, created_at desc, id desc);
--   create index concurrently if not exists jobs_dead_queue_idx on jobs (queue) where state = 'dead';
-- Check that none is left INVALID by a failed build (pg_index.indisvalid). They
-- are not built concurrently here because every API pod migrates on start: a
-- concurrent build waits for the other pods' sessions queued on the migration lock,
-- and that wait deadlocks.

-- Listing filtered by state, newest first, without walking every finished row
-- (`?state=dead` on a table of succeeded jobs).
create index if not exists jobs_state_created_idx on jobs (state, created_at desc, id desc);

-- Listing filtered by queue, newest first, for queues that are rare in the table.
create index if not exists jobs_queue_created_idx on jobs (queue, created_at desc, id desc);

-- The dead-jobs gauge: an index-only count per queue that never touches the far
-- larger set of succeeded rows.
create index if not exists jobs_dead_queue_idx on jobs (queue) where state = 'dead';
