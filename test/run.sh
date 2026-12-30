#!/usr/bin/env bash
# Runs the tests in containers; needs Docker only. From any directory:
#   test/run.sh up             start PostgreSQL, Kafka, Go, Node.js and PHP
#   test/run.sh check          formatters, linters, known vulnerabilities, the three write functions, the step to a new release
#   test/run.sh go <args>      the go command in both modules, for example: go test -race ./...
#   test/run.sh npm <args>     npm, for example: npm run format
#   test/run.sh composer <args>
#   test/run.sh bench          build the image of the relay and measure it
#   test/run.sh down           remove exactly what "up" created
set -euo pipefail
cd "$(dirname "$0")/.."
OWNER=$(stat -c %u:%g .) # the containers write node_modules, .vendor and .run here
export OWNER COMPOSE_IGNORE_ORPHANS=1
mkdir -p .run
chown "$OWNER" .run
[ -f .run/env ] || (umask 077; for name in PG KAFKA; do echo "TEST_${name}_PASSWORD=$(openssl rand -hex 16)"; done > .run/env)
. .run/env
dc() { docker compose --env-file .run/env -f test/compose.yml "$@"; }

# run SERVICE FOLDER COMMAND...
run() { docker exec -e DATABASE_URL -e APP_DATABASE_URL -e RELAY_DATABASE_URL -w "/src/$2" "outbox-test-$1-1" "${@:3}"; }

url() { echo "postgres://$1_$2:$TEST_PG_PASSWORD@postgres:5432/$1_db?sslmode=disable"; }

# database NAME: a new and empty one. The password goes through stdin so it does not show in the process list of the host.
database() {
  { printf "\\set name %s\n\\set password '%s'\n" "$1" "$TEST_PG_PASSWORD"; cat test/database.sql; } |
    docker exec -i outbox-test-postgres-1 psql -qX -v ON_ERROR_STOP=1
}

# migrate FOLDER NAME
migrate() { DATABASE_URL=$(url "$2" migrate) run go "$1" sh migrate.sh; }

# writer_database: a new one with the table of this folder, for the tests of its write functions
writer_database() {
  database writer
  migrate . writer
  APP_DATABASE_URL=$(url writer app) RELAY_DATABASE_URL=$(url writer relay)
  export APP_DATABASE_URL RELAY_DATABASE_URL
}

# writers FOLDER NAME: the tests of the write functions in FOLDER against the database NAME, whatever release its table is
writers() {
  local APP_DATABASE_URL RELAY_DATABASE_URL
  APP_DATABASE_URL=$(url "$2" app) RELAY_DATABASE_URL=$(url "$2" relay)
  export APP_DATABASE_URL RELAY_DATABASE_URL
  run go "$1" go test -count=1 .
  run node "$1" npm test
  run php "$1" composer test
}

# upgrade OLD NEW: folders of two releases. While a service is deployed, the old one writes to the table of the new one.
upgrade() {
  local before after count=(docker exec outbox-test-postgres-1 psql -qXAt -d upgrade_db -c 'SELECT count(*) FROM outbox')
  database upgrade
  migrate "$1" upgrade
  writers "$1" upgrade
  before=$("${count[@]}")
  migrate "$2" upgrade
  after=$("${count[@]}")
  [ "$before" -gt 0 ] && [ "$before" = "$after" ] || { echo "events before the upgrade: $before, after: $after" >&2; exit 1; }
  writers "$1" upgrade
}

case "${1:-}" in
up)
  dc up -d --build --wait postgres kafka go node php
  printf 'SCRAM-SHA-512=[password=%s]' "$TEST_KAFKA_PASSWORD" | docker exec -i outbox-test-kafka-1 sh -c \
    '/opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9091 --alter --entity-type users --entity-name relay --add-config "$(cat)"'
  # Only Write (which implies Describe) on topics that start with "rt". This is all the relay needs.
  docker exec outbox-test-kafka-1 /opt/kafka/bin/kafka-acls.sh --bootstrap-server localhost:9091 \
    --add --allow-principal User:relay --operation Write --topic rt --resource-pattern-type prefixed >/dev/null
  ;;
check)
  unformatted=$(run go . sh -c 'gofmt -l *.go relay')
  [ -z "$unformatted" ] || { echo "not formatted: $unformatted" >&2; exit 1; }
  for module in . relay; do
    run go $module go vet ./...
    run go $module go mod tidy -diff
    run go $module go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
    run go $module go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
  done
  writer_database
  run node . npm ci
  run node . npm run check
  run php . composer validate --strict
  run php . composer install --no-interaction --no-progress
  run php . composer check

  echo "== the write functions of this release on the table of a next one"
  rm -rf .run/next
  mkdir .run/next
  cp -R migrate.sh migrations .run/next/
  cp test/next/*.sql .run/next/migrations/
  upgrade . .run/next

  # git runs in the container, as the owner of the folder; on the host it can refuse the folder of another user.
  run go . git rev-parse -q --verify HEAD >/dev/null
  previous=$(run go . git describe --tags --abbrev=0 --match 'v*' HEAD^ 2>/dev/null || true)
  if [ -z "$previous" ]; then
    grep -q '"version": "0.1.0"' package.json || { echo "no tag of an earlier release; fetch the tags" >&2; exit 1; }
    echo "== 0.1.0 is the first release, there is no earlier one to upgrade from"
  else
    echo "== the write functions of $previous on the table of this release"
    changed=$(run go . git diff --name-only --diff-filter=MDR "$previous" -- migrations)
    [ -z "$changed" ] || { echo "released in $previous, write a new migration instead of changing: $changed" >&2; exit 1; }
    run go . sh -ec 'rm -rf .run/previous; mkdir .run/previous; git archive "$1" | tar x -C .run/previous' sh "$previous"
    run node .run/previous npm ci
    run php .run/previous composer install --no-interaction --no-progress
    upgrade .run/previous .
    writers . upgrade
  fi
  ;;
go)
  shift
  writer_database
  run go . go "$@"
  # A test of the relay asks for a real broker outage through files, because it has no access to Docker.
  rm -f .run/kafka-*
  ( while sleep 0.2; do
      if [ -f .run/kafka-stop ]; then docker stop outbox-test-kafka-1 >/dev/null; rm -f .run/kafka-stop; fi
      if [ -f .run/kafka-start ]; then docker start outbox-test-kafka-1 >/dev/null; rm -f .run/kafka-start; fi
    done ) &
  helper=$!
  trap 'kill $helper' EXIT
  run go relay go "$@"
  ;;
npm)
  run node . "$@"
  ;;
composer)
  run php . "$@"
  ;;
bench)
  dc --profile bench build -q relay
  rm -rf .run/bench; mkdir .run/bench; chown 10001 .run/bench
  ( until [ -f .run/bench/ready ]; do sleep 0.2; done
    dc --profile bench up -d relay
    pid=$(docker inspect -f '{{.State.Pid}}' outbox-test-relay-1)
    cpu() { awk '/^usage_usec/ {print $2}' "/sys/fs/cgroup/system.slice/docker-$(docker inspect -f '{{.Id}}' "$1").scope/cpu.stat"; }
    while [ -d "/proc/$pid" ] && sleep 0.5; do # resident memory in kB, then CPU time in microseconds of the relay and of PostgreSQL
      echo "$(awk '/^VmRSS/ {print $2}' "/proc/$pid/status") $(cpu outbox-test-relay-1) $(cpu outbox-test-postgres-1)" > .run/bench/sample.tmp
      mv .run/bench/sample.tmp .run/bench/sample
    done ) &
  helper=$!
  trap 'kill $helper' EXIT
  docker exec -e RELAY_BENCH=1 -w /src/relay outbox-test-go-1 go test -count=1 -timeout 30m -v -run TestBench .
  docker inspect -f 'OOMKilled={{.State.OOMKilled}} restarts={{.RestartCount}} health={{.State.Health.Status}}' outbox-test-relay-1
  docker logs outbox-test-relay-1 2>&1 | grep -v '"level":"INFO"' | cut -c1-300 | sort | uniq -c | head -20 || true
  dc --profile bench rm -sfv relay
  ;;
down)
  dc --profile bench down -v --rmi local
  rm -rf .run
  ;;
*)
  sed -n '2,9s/^# *//p' "$0" >&2
  exit 2
  ;;
esac
