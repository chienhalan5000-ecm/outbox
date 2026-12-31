-- migrate:up
-- aggregate_id is the Kafka key, 36 characters when it is a uuid. The relay limits one read by the size of the payloads only, so
-- 50 rows with an id of 5 MB took all its memory, and it works for every service.
--
-- Not NOT VALID, for the same reason as outbox_version_check: a longer id that is already there stops this and nothing changes.
-- Inserts of the service queue behind this lock, so it does not wait long. After "lock timeout" run it again.
SET LOCAL lock_timeout = '5s';
ALTER TABLE public.outbox ADD CONSTRAINT outbox_aggregate_id_length CHECK (length(aggregate_id) <= 200);

-- migrate:down
SET LOCAL lock_timeout = '5s';
ALTER TABLE public.outbox DROP CONSTRAINT outbox_aggregate_id_length;
