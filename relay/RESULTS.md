# Relay: results

Measured while the relay lived in the repo `infra`; `outbox.sql` is now `../migrations/20261224000002_outbox.sql`. The run after the
move is at the end.

Run on 2026-12-23 and 24 on the PC (VirtualBox VM, 16 vCPU, 15 GB RAM, Docker 29.8.0), while the platform containers of
`ecm-dev` ran next to it, mostly idle. PostgreSQL 18.7, Apache Kafka 4.4.0 (one KRaft node, SASL SCRAM-SHA-512, ACLs on),
Go 1.27.5. Images are pinned by digest in `Dockerfile` and `test/compose.yml`.

## Tests

    test/run.sh go test -race -count=3 -v .

    87 x PASS, 0 x FAIL, 0 x DATA RACE        (29 tests, 3 times; the benchmark is skipped)
    112713 events, faults map[ack lost:6 kafka down:13 kill:27 sessions ended:10], 217 duplicates
    91477 events, faults map[ack lost:6 kafka down:13 kill:27 sessions ended:10], 1157 duplicates
    129105 events, faults map[ack lost:6 kafka down:13 kill:27 sessions ended:10], 3084 duplicates
    ok  	github.com/chienhalan5000-ecm/infra/relay	483.909s

What each test proves:

| Promise | Test | How it is forced |
|---|---|---|
| Order per aggregate with concurrent writers | `ConcurrentWritersKeepOrder`, `RowsOfOneAggregateInSeveralPartitions` | 16 writers, 4,000 events, 20 aggregates |
| No loss, duplicates keep `event_id` | `KilledBetweenSendAndMark` | A table lock lets the relay read and send but not mark, then SIGKILL: exactly 40 of 40 are sent twice |
| One active relay, takeover | `SecondRelayTakesOverWhenTheFirstDies`, `...Freezes` | SIGKILL, SIGSTOP |
| Lost lock session stops sending | `LosingTheLockSessionStopsSending`, `...StopsRetries` | `pg_terminate_backend`, the test takes the lock, new rows must stay unsent; also with a batch already inside the Kafka client |
| Kafka outage | `KafkaUnreachableThenBack`, `LostAcknowledgementIsNotADuplicate`, `BrokerStoppedThenStarted` | A TCP proxy cuts the connection, then drops only the answers; then a real `docker stop` |
| Wrong `type` never sent | `WrongPrefixBlocksOnlyItsAggregate`, `ManyBlockedAggregatesDoNotStarveTheRest` | 5,000 rows behind one bad row, 3,500 blocked aggregates |
| Rejected row blocks only its aggregate | `RejectedRowBlocksOnlyItsAggregate` | 3 MB (client refuses), 50 kB with a 20 kB topic limit (broker refuses), 30 healthy aggregates in the same batches |
| Headers unchanged | `MessageCarriesTheRowUnchanged` | Odd, empty and missing `traceparent`, version above 2^53 |
| Broken source stops nobody else | `BrokenSourceDoesNotStopTheOthers` | Database refuses connections, topic missing, DSN file missing, in one relay |
| Roles | `RolesCanOnlyDoTheirPart` | The app role starts with every default privilege |
| Partitions | `Maintain...`, `InsertWorksWithoutAPartitionForToday` | Unpublished, uncommitted, and just committed rows |
| Shutdown | `Stop...` | SIGTERM while draining, before the acknowledgement, before the mark, with Kafka down |
| Everything together | `RandomFaults` | 60 s, two relays, 27 SIGKILL, 13 cuts, 6 lost answers, 10 ended sessions, 91,000 to 129,000 events |

After every relay process the harness also checks its log for the race detector, a marker that is in every payload, and
the passwords.

### Red first

`outbox.sql` was first written the obvious way (default grants, drop by date) and the relay as "read, send, mark". Extract
of the failures that drove the final code:

    TestRolesCanOnlyDoTheirPart: app: UPDATE outbox_default SET published_at = now(): got "", want "42501"
    TestMaintainNeverDropsUnpublishedRows: exists: pending=false done=false recent=true, want true false true
    TestMaintainGivesUpWhenThePartitionIsInUse: timeout: context deadline exceeded
    TestInsertWorksWithoutAPartitionForToday: updated partition constraint for default partition ... would be violated
    TestSecondRelayTakesOverWhenTheFirstDies: both relays are active
    TestLosingTheLockSessionStopsSending: no rows in result set        (there was no lock to end)
    TestKafkaUnreachableThenBack: oldest unpublished age is 0 s after 4 s without Kafka
    TestWrongPrefixBlocksOnlyItsAggregate: blocked_aggregates = 0, want 2
    TestRejectedRowBlocksOnlyItsAggregate: timeout after 30s: the healthy aggregates
    TestBrokenSourceDoesNotStopTheOthers: timeout after 5s: the broken source to be reported

Order, headers, crash, broker stop and random faults were red against an empty program and passed already with the simple
version. For those the proof that the test can fail is the next table.

### Breaking the code on purpose

Each change was made in a copy, and the named test had to fail.

| Change | Failure |
|---|---|
| Mark before sending | `RandomFaults`: `version 150 came after 148` (149 is lost); `KilledBetweenSendAndMark` |
| Ignore the result of the lock | `both relays are active` |
| Ignore the end of the lock session | `StopsSending`: relay does not notice |
| Leave the Kafka client open when the lock is lost | `StopsRetries`: relay hangs in the send |
| No `idle_session_timeout` | `Freezes`: no takeover in 25 s |
| `ORDER BY created_at` instead of `id` | `ConcurrentWritersKeepOrder`: `version 9 came after 7` |
| Several rows of one aggregate in flight | `RejectedRow`: later rows overtook the rejected one (2 unpublished, want 8) |
| Blame every row of a rejected batch | `RejectedRow`: a healthy aggregate was blocked |
| Read blocked aggregates again on every poll | `WrongPrefix`: healthy aggregate starves |
| Check the prefix without the dot | `WrongPrefix`: 1 blocked, want 2 |
| Never forget a block | `WrongPrefix`: alert stays after the operator settled the row |
| Idempotence off | `LostAcknowledgement`: 5 duplicates |
| Trim `traceparent` | `MessageCarriesTheRowUnchanged` |
| Log the payload | `the log contains "canary-..."` |
| Do not mark after a stop | `StopWaitsForTheAcknowledgement`: 40 rows sent but not marked |
| Use the stop context for the UPDATE | `StopMarksWhatWasSent`: the same |
| Drop without looking again after the lock | `MaintainLooksAgainAfterTheLock`: partition with an unsent row dropped |

Two of these were not caught at first, and the tests were made stricter: "blame every row" and "do not mark after a stop".

One test was changed to fit the code: `KilledBetweenSendAndMark` used 300 rows and expected them in one batch. When the
first batch became 50 rows, the relay stopped at the first mark as intended and the other 250 were never sent. It now uses
40 rows; the assertion (every sent row comes twice, none is lost) is the same.

## Measurements

    test/run.sh bench

The real image with the limits of the platform (128 MB, read-only, no capabilities), 9 sources, payload 500 B unless noted.
CPU is CPU time, read from the cgroups. The PostgreSQL column is the test server only.

| Case | Time | Rate | Relay peak RSS | Relay CPU | PostgreSQL CPU |
|---|---|---|---|---|---|
| Idle, 9 sources | 30 s | | 17 MiB | 0.87 s | 1.69 s |
| Drain 100,000 rows, 10,000 aggregates | 1.22 s | 82,000/s | 27 MiB | 0.70 s | 1.29 s |
| Drain 100,000 rows, 100 aggregates | 1.53 s | 65,000/s | 24 MiB | 0.93 s | 1.68 s |
| Drain 10,000 rows of one aggregate (worst case) | 1.90 s | 5,300/s | 25 MiB | 1.69 s | 0.46 s |
| Drain 9 x 20,000 rows at once | 1.12 s | 160,000/s | 48 MiB | 1.54 s | 3.19 s |
| Drain 9 x 100 rows of 900 kB | 1.91 s | 472/s | 104 MiB | 2.61 s | 8.72 s |
| Drain 100,000 rows while another transaction stays open | 1.69 s | 59,000/s | 57 MiB | 0.52 s | 2.71 s |

Commit to Kafka, measured from just before `COMMIT` to the broker's append time, 20 events per second:

| Case | Events | p50 | p95 | Max | PostgreSQL CPU |
|---|---|---|---|---|---|
| Normal | 1,200 | 50 ms | 97 ms | 158 ms | 7% of one core |
| 100,000 published rows that vacuum may not clean yet | 400 | 67 ms | 141 ms | 178 ms | 28% |
| 100,000 rows waiting behind a blocked one | 400 | 95 ms | 212 ms | 283 ms | 30% |

The normal latency is the poll interval of 100 ms; a single confirmed send took 0.14 ms in a separate probe.

Takeover, 10 runs each: 0.73 to 0.81 s after SIGKILL (the waiting relay asks once per second, so up to about 1 s), 14.6 to
14.9 s after SIGSTOP (`idle_session_timeout` is 15 s). The lost lock session is noticed within milliseconds.

**The disk decides the drain rate.** The case with 9 sources took 0.7 to 1.5 s in most runs and 9 to 14 s in others. In
the slow runs `vmstat` showed the VM disk falling from about 500 MB/s to 50 MB/s with 20 to 50% I/O wait, and PostgreSQL
sessions waiting on `WALWrite`. All databases share one WAL, so this hits every service, not only the relay.

**Memory was a real problem.** The first version read up to 8 MB per batch and was killed by the kernel at 256 MB when 9
sources had 900 kB payloads. Now a batch stops at 1 MB, starts with 50 rows, and `GOMEMLIMIT` is 100 MiB.

`govulncheck` v1.11.0, database of 2026-12-16: `No vulnerabilities found.` (also with `-test`). Image 27.7 MB, statically
linked.

## Table design

    infra/labs/outbox-table/run.sh

Run on 2026-12-25 on the same PC, PostgreSQL 18.7 in a container with 2 GB and 4 CPUs, 1,000,000 rows, payload 489 B on
average, marked as published in 10 steps with a vacuum after each.

| Table | Heap | Indexes |
|---|---|---|
| `outbox`, nothing published | 710 MB | 51 MB |
| `outbox`, everything published | 781 MB | 51 MB (`outbox_unpublished` keeps its 21 MB until the partition is dropped) |
| `processed_event` | 50 MB | 38 MB |

- None of the 1,000,000 marks was a HOT update, because `published_at` is in the condition of `outbox_unpublished`.
- The poll with 1,000,000 published and 200 new rows: 0.17 ms, 16 buffers, one index scan in each of 9 partitions.
- `UNIQUE (event_id)` is refused: `unique constraint on partitioned table must include all partitioning columns`.
- Accepted by the table: the same `event_id` twice, and `version` -5. The consumer in `search` wants a version from 1 up.
- Refused with `permission denied`: the app role reading or using `RETURNING id`, the relay role deleting or changing `payload`.

## Choices

**Kafka client: franz-go 1.22.4.** Checked on 2026-12-23 in the repositories, the Go proxy and Context7.

| | franz-go | confluent-kafka-go |
|---|---|---|
| Latest release | 1.22.5, 2026-12-23; 1.22.4, 2026-12-02 | 2.16.1, 2026-10-27 |
| SCRAM-SHA-512, idempotence | Yes, idempotence is the default | Yes |
| cgo | No | Required (librdkafka); its README says `CGO_ENABLED` must not be 0 |
| Open issues | 8 | 281 |

Without cgo the binary is static on a distroless image. 1.22.5 was a few hours old, so 1.22.4 was taken; it has the
security fixes. PostgreSQL driver: pgx 5.13.0 (2026-11-11). Nothing else is imported directly by the relay.

**One row per aggregate in flight.** The client fails all buffered records of a partition together, but a record refused
before it is buffered fails alone, and records buffered after a failure are sent. So a rejected row could be overtaken
(the table above shows it happening). The relay therefore sends the next row of an aggregate only after the one before is
confirmed. Different aggregates still share a batch. The price is the 5,300/s for a single aggregate.

**Overlap of two relays is harmless for order.** Both always send the oldest unpublished rows of an aggregate first, so
whatever the overlap, the first copy of each event is in order. Duplicates remain possible.

**Asking for the lock every second** instead of waiting in `pg_advisory_lock`: a waiting statement keeps a snapshot, and
that stops vacuum in the whole database.

**`idle_session_timeout` on the lock session** instead of TCP keepalive: a frozen process still answers keepalives.

**A default partition.** Without it, a relay that is off for 8 days would make every insert of the service fail. Rows in it
are sent normally and deleted after 7 days. While it holds rows of a day, that day's partition is not created.

**No compression.** KafkaJS reads only GZIP without extra packages (kafka.js.org, 2026-12-23), and franz-go defaults to snappy.

**A broken topic or login is not the fault of a row.** Only "too large", "invalid record" and "invalid timestamp" block an
aggregate. Everything else pauses the source, up to 30 s between tries.

## Not proven

- MongoDB outbox for `review`: out of scope, not started.
- Loss of a Kafka broker. There is one node, so `acks=all` means one copy.
- A PostgreSQL crash or failover, and a network that goes silent without closing connections. The second should behave like
  the frozen relay, but only that one was tested.
- The relay against the real platform containers and secrets.
- Days of running, and partition maintenance across a real midnight.
- Consumers: that they skip a repeated `event_id` is their own test.
- Changing the partition count of a topic. It moves keys, so order can break (ADR 0009).
- Kafka over TLS. The contract has only SASL.
- OTLP export: not implemented.
- Image scan with Trivy and OSV-Scanner: not run.
- Speed on production hardware.

A transaction that stays open for a long time, or a blocked aggregate with a very long queue, makes every poll slower. The
relay then polls less often (up to 1 s), but at 100,000 rows this still costs about 30% of one core, above the 10% review
threshold of ADR 0010 on a small server.

## After the move to this repository

`test/run.sh go test -race -timeout 15m -v ./...` on 2026-12-30, on the same PC, at commit bc4331c, with the table made by `migrate.sh`: every test
passes, the benchmark is skipped, no data race. `TestRandomFaults`: 89,857 events, 56 faults, 1,910 duplicates, nothing lost and nothing
out of order. The benchmark was not run again, because the code of the relay did not change.
