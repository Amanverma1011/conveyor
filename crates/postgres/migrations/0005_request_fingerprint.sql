-- conveyor schema v5: detect an idempotency key reused for a different request.
--
-- Holds a hash of the enqueue request, set only when the request has an idempotency
-- key. Rows from earlier releases have none; a repeat of their key keeps returning
-- the original job, as before.

alter table jobs add column request_fingerprint text;
