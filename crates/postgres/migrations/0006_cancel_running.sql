-- conveyor schema v6: cancelling a job that is already running.
--
-- An operator sets the request; the worker sees it at its next heartbeat, stops the
-- handler and records the job as cancelled through its lease. A worker of an earlier
-- release ignores the request and finishes the job normally.

alter table jobs add column cancel_requested_at timestamptz;
