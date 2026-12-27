-- conveyor schema v10: an optional group per job (a tenant, a campaign, an event).
--
-- The index serves listing, counting, cancelling and retrying one group. It is partial,
-- so jobs without a group cost nothing. No existing row has a group, so it builds fast.

alter table jobs add column group_key text;

create index jobs_group_idx on jobs (queue, group_key, state, created_at desc, id desc)
    where group_key is not null;
