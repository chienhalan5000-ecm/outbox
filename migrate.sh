#!/bin/sh
# Creates or updates the outbox table. Needs dbmate and DATABASE_URL with the role <svc>_migrate. Run it before the migrations
# of the service. It keeps its own list of applied files: in one list with the service, dbmate --strict would refuse a release
# of this package that is older than the newest migration of the service.
exec dbmate --no-dump-schema --migration-lock --migrations-table outbox_migrations --migrations-dir "$(dirname "$0")/migrations" migrate --strict
