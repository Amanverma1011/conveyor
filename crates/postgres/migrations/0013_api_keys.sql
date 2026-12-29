-- conveyor schema v13: API keys.

-- `key_hash` is the SHA-256 of the secret; the secret itself is never stored. Revoked
-- keys keep their row, so a list still shows who had access.
create table api_keys (
    id           uuid        primary key,
    name         text        not null,
    role         text        not null check (role in ('producer', 'worker', 'admin')),
    -- empty: every queue
    queues       text[]      not null default '{}',
    rate_per_sec integer     check (rate_per_sec >= 1),
    key_hash     text        not null unique,
    created_at   timestamptz not null default now(),
    last_used_at timestamptz,
    revoked_at   timestamptz
);
