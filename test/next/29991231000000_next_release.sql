-- migrate:up
-- Not a migration of the package. test/run.sh adds it as "the next release", to prove that the write functions of today
-- still work after the table has changed. The rule for a new column is in README.md.
ALTER TABLE public.outbox ADD COLUMN next_release smallint;

-- migrate:down
ALTER TABLE public.outbox DROP COLUMN next_release;
