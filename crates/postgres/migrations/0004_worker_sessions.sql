-- conveyor schema v4: which kinds the connected workers can run.
--
-- Workers claim only the kinds they have a handler for, so a job of a kind nobody
-- runs waits instead of failing. This table makes that wait visible: a ready job
-- whose kind is in no live session has no worker.
--
-- One row per worker session, refreshed every few seconds and deleted when the
-- worker stops. Rows of crashed workers go stale and are purged.

create table worker_sessions (
    session_id   uuid        primary key,
    worker_id    text        not null,
    queue        text        not null,
    kinds        text[]      not null,
    transport    text        not null check (transport in ('in_process', 'websocket')),
    started_at   timestamptz not null default now(),
    last_seen_at timestamptz not null default now()
);

create index worker_sessions_live_idx on worker_sessions (queue, last_seen_at);
