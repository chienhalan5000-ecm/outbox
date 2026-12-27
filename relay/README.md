# Outbox relay

One Go process that reads the outbox table of every publishing service and sends the events to Kafka (ADR 0010, and
`notes/STAGE2B-CONTRACT.md` in `infra`). Numbers, test evidence and limits are in [RESULTS.md](RESULTS.md). It is a Go module of
its own, so that a service with the write function does not get the Kafka client.

## What it promises

- Every committed row reaches `<svc>.events` at least once. A crash can cause duplicates with the same `event_id`, so
  consumers must store `event_id`.
- The first delivery of the events of one aggregate is in commit order. There is no order between aggregates.
- A row that can never be sent (its `type` does not start with `<svc>.`, or Kafka rejects it) stops only its own aggregate.
  It is retried with a growing pause up to 5 minutes, and never skipped.
- One relay works per database. A second one waits, and takes over about 1 second after the first dies, or about 15
  seconds after it hangs.

## What a publishing service does

It installs this package, see the [README of the repository](../README.md). `aggregate_id` is an internal id, because it is
written to the log when a row is blocked. The payload stays under 1,000,000 bytes.

## Configuration

| Variable | Meaning |
|---|---|
| `RELAY_SOURCES_FILE` | JSON list of `{"name", "dsn_file", "topic"}`. The topic must be `<name>.events`, or the relay does not start |
| `KAFKA_BROKERS` | Comma separated `host:port` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD_FILE` | SASL SCRAM-SHA-512, no TLS |
| `HTTP_ADDR` | Default `:8080` |

`OTEL_EXPORTER_OTLP_ENDPOINT` is accepted but nothing is exported; the relay logs a warning. The dev collector scrapes
`/metrics`.
The DSN must point to PostgreSQL itself, not to PgBouncer: the lock belongs to the session. Each source needs 2
connections, and 1 more for a waiting second relay. The Kafka user needs only `Write` on the topics.

## HTTP

`/healthz` answers 200 while the process runs. It stays 200 when a source is broken, because a restart would stop the
healthy sources too. `relay healthcheck` calls it. `/metrics` has, with a `source` label:

| Metric | Alert when |
|---|---|
| `ecm_relay_source_active` | the sum over all relays is 0 for a minute: nobody publishes this database |
| `ecm_relay_oldest_unpublished_age_seconds` | p95 over 5 s for an hour (ADR 0010), or any value over 60 s |
| `ecm_relay_blocked_aggregates` | above 0 |
| `ecm_relay_published_total` | not an alert, used for the rate |

## When an aggregate is blocked

The log line `aggregate is blocked by a row that cannot be sent` has `source`, `outbox_id`, `event_id`, `aggregate_id` and
the reason. Fix the cause as `<svc>_migrate`: correct the row, or raise `max.message.bytes` of the topic. To give the
event up, set its `published_at`; consumers will then see a gap in `version`. The relay notices within 5 minutes.

## Tests

    ../test/run.sh up
    ../test/run.sh go test -race ./...    # about 4 minutes, the write function in Go included
    ../test/run.sh bench                  # about 4 minutes, measures the real image
    ../test/run.sh down
