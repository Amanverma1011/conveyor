-- conveyor schema v11: claim each kind through its own part of the index.
--
-- The old indexes had no kind, so a claim read every ready job of a kind it could not
-- take before it reached one it could. With the kind in front, a claim touches only
-- kinds its worker handles, however many other jobs wait.
--
-- The new indexes replace the old ones instead of joining them: every waiting job is
-- in both, and each costs a write per enqueue and per claim. Workers of the previous
-- release still claim correctly during a rollout, but sort the waiting jobs of their
-- queue each time. CREATE INDEX blocks writes to jobs while it builds; the indexes are
-- partial on waiting jobs, so that is short unless the backlog is huge.

--
-- `parked` takes waiting jobs of a paused group out of these indexes, so a large paused
-- group costs claims nothing either. It is only about speed: the pause itself is in the
-- table `pauses`. `group_key` is included so that counting ready jobs stays on the index.

alter table jobs add column parked boolean not null default false;

create index jobs_kind_priority_idx on jobs (queue, kind, priority desc, run_at, id)
    include (group_key)
    where state = 'available' and not parked;
create index jobs_kind_age_idx on jobs (queue, kind, run_at, id)
    where state = 'available' and not parked;
create index jobs_parked_idx on jobs (queue, group_key)
    where state = 'available' and parked;

drop index jobs_claim_idx;
drop index jobs_oldest_idx;
