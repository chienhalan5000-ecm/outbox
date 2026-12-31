-- migrate:up
-- A version starts at 1 and only goes up. A smaller one is refused here, in the transaction of the service that wrote it, and
-- not later by the consumer, which would put the event into its dead-letter topic.
--
-- Not NOT VALID: with a wrong row in the table the relay could then no longer set published_at on that row. A plain ADD
-- CONSTRAINT stops and changes nothing. outbox_maintain() copies the constraint into the partitions it makes later.
--
-- Inserts of the service queue behind this lock, so it does not wait long. After "lock timeout" run it again.
SET LOCAL lock_timeout = '5s';
ALTER TABLE public.outbox ADD CONSTRAINT outbox_version_check CHECK (version > 0);

-- migrate:down
SET LOCAL lock_timeout = '5s';
ALTER TABLE public.outbox DROP CONSTRAINT outbox_version_check;
