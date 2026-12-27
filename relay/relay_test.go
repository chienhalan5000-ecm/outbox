package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestConcurrentWritersKeepOrder(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r := startRelay(t, s)
	s.write(16, 4000, 20)
	s.waitDrained(30 * time.Second)
	if dup := s.verify(); dup != 0 {
		t.Errorf("%d duplicates without any failure", dup)
	}
	if n, _ := r.metric("ecm_relay_published_total", s); n != 4000 {
		t.Errorf("published_total = %v, want 4000", n)
	}
	r.stop()
}

func TestMessageCarriesTheRowUnchanged(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	traces := map[string]*string{"none": nil}
	for name, v := range map[string]string{
		"normal": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"future": "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-what-comes-next",
		"broken": " Trace\tđặc biệt \r\n;\"' ",
		"empty":  "",
	} {
		traces[name] = &v
	}
	for name, v := range traces {
		_, err := s.app.Exec(t.Context(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, traceparent)
			VALUES (gen_random_uuid(), $1, $2, 9007199254740993, '{"b": 1.50, "a": "đơn hàng \u0041", "nested": {"x": [null, true]}}', $3)`,
			s.Name+".thing.changed", name, v)
		check(t, err)
	}
	startRelay(t, s)
	s.waitDrained(20 * time.Second)
	got := s.messages()
	if len(got) != len(traces) {
		t.Fatalf("%d messages, want %d", len(got), len(traces))
	}
	for _, m := range got {
		want := map[string]string{"type": s.Name + ".thing.changed", "version": "9007199254740993"}
		var id string
		check(t, s.admin.QueryRow(t.Context(), "SELECT event_id::text FROM outbox WHERE aggregate_id = $1", m.key).Scan(&id))
		want["event_id"] = id
		if v := traces[m.key]; v != nil {
			want["traceparent"] = *v
		}
		if fmt.Sprintf("%q", m.headers) != fmt.Sprintf("%q", want) {
			t.Errorf("%s: headers %q, want %q", m.key, m.headers, want)
		}
		if n := s.count("SELECT count(*) FROM outbox WHERE aggregate_id = $1 AND payload = $2::text::jsonb", m.key, m.value); n != 1 {
			t.Errorf("%s: value %s is not the payload", m.key, m.value)
		}
		if !strings.Contains(m.value, "1.50") {
			t.Errorf("%s: number lost its scale: %s", m.key, m.value)
		}
	}
}

// A transaction that began before midnight can write after one that began later. The id decides, not the partition.
func TestRowsOfOneAggregateInSeveralPartitions(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	s.addPartition(-1, true)
	s.exec("DELETE FROM outbox")
	for version, age := range []string{"0", "1 day", "30 days", "1 day", "0"} {
		s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at)
			VALUES (gen_random_uuid(), $1, 'a', $2, '{}', now() - $3::text::interval)`, s.Name+".x", version+1, age)
	}
	startRelay(t, s)
	s.waitDrained(20 * time.Second)
	s.verify()
}

// A lock that allows reads but blocks UPDATE holds the relay exactly between "Kafka confirmed" and "marked".
// 40 rows fit in its first batch.
func TestKilledBetweenSendAndMark(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	s.write(4, 40, 10)
	tx, err := s.admin.Begin(t.Context())
	check(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "LOCK TABLE outbox IN SHARE MODE")
	check(t, err)

	r := startRelay(t, s)
	waitFor(t, "40 messages in Kafka", 20*time.Second, func() bool { return len(s.messages()) >= 40 })
	if n := s.unpublished(); n != 40 {
		t.Fatalf("%d unpublished rows, want 40: the kill would not be between send and mark", n)
	}
	r.kill()
	check(t, tx.Rollback(t.Context()))

	startRelay(t, s)
	s.waitDrained(20 * time.Second)
	if dup := s.verify(); dup != 40 {
		t.Errorf("%d duplicates with the same event_id, want 40", dup)
	}
}

func (s *testSource) locks() int {
	s.t.Helper()
	return s.count(`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted
		AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`)
}

func activeOf(t *testing.T, s *testSource, relays ...*relay) (active, standby *relay) {
	t.Helper()
	waitFor(t, "one active relay", 25*time.Second, func() bool {
		a, b := relays[0].active(s), relays[1].active(s)
		if a && b {
			t.Fatal("both relays are active")
		}
		active, standby = relays[0], relays[1]
		if b {
			active, standby = standby, active
		}
		return a || b
	})
	return active, standby
}

func TestSecondRelayTakesOverWhenTheFirstDies(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r1, r2 := startRelay(t, s), startRelay(t, s)
	active, standby := activeOf(t, s, r1, r2)

	var writers sync.WaitGroup
	writers.Go(func() { s.write(8, 4000, 20) })
	waitFor(t, "some rows published", 10*time.Second, func() bool {
		n, _ := active.metric("ecm_relay_published_total", s)
		return n > 200
	})
	if standby.active(s) || s.locks() != 1 {
		t.Fatalf("standby active=%v, %d locks", standby.active(s), s.locks())
	}
	active.kill()
	took := waitFor(t, "takeover", 5*time.Second, func() bool { return standby.active(s) })
	t.Logf("takeover after SIGKILL: %s", took)
	writers.Wait()
	s.waitDrained(20 * time.Second)
	t.Logf("%d duplicates", s.verify())
	standby.stop()
}

// A frozen process keeps its TCP connection open, so only the server can take the lock away.
func TestSecondRelayTakesOverWhenTheFirstFreezes(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r1, r2 := startRelay(t, s), startRelay(t, s)
	active, standby := activeOf(t, s, r1, r2)
	check(t, active.cmd.Process.Signal(syscall.SIGSTOP))
	s.write(4, 400, 10)
	took := waitFor(t, "takeover", 25*time.Second, func() bool { return standby.active(s) })
	t.Logf("takeover after SIGSTOP: %s", took)
	s.waitDrained(10 * time.Second)
	check(t, active.cmd.Process.Signal(syscall.SIGCONT))
	waitFor(t, "the old relay to notice", 5*time.Second, func() bool {
		v, ok := active.metric("ecm_relay_source_active", s)
		return ok && v == 0
	})
	s.write(4, 400, 10)
	s.waitDrained(10 * time.Second)
	if dup := s.verify(); dup != 0 {
		t.Errorf("%d duplicates", dup)
	}
}

// takeLock ends the session that holds the relay's lock and takes the lock before the relay can come back.
func (s *testSource) takeLock() (release func()) {
	s.t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, adminURL(s.Name+"_db"))
	check(s.t, err)
	var pid uint32
	var key int64
	check(s.t, conn.QueryRow(ctx, `SELECT pid, (classid::bigint << 32) | objid::bigint FROM pg_locks WHERE locktype = 'advisory'
		AND granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&pid, &key))
	locked := make(chan error, 1)
	go func() {
		_, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", key)
		locked <- err
	}()
	waitFor(s.t, "the test to queue for the lock", 5*time.Second, func() bool {
		return s.count(`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`) == 1
	})
	s.exec("SELECT pg_terminate_backend($1)", pid)
	check(s.t, <-locked)
	return func() { conn.Close(ctx) }
}

func TestLosingTheLockSessionStopsSending(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r := startRelay(t, s)
	s.write(4, 100, 5)
	s.waitDrained(20 * time.Second)

	release := s.takeLock()
	took := waitFor(t, "the relay to notice", 3*time.Second, func() bool { return !r.active(s) })
	t.Logf("noticed the lost session after %s", took)
	s.write(4, 100, 5)
	time.Sleep(3 * time.Second)
	if n := len(s.messages()); n != 100 {
		t.Errorf("%d messages, want 100: rows were sent without the lock", n)
	}
	release()
	s.waitDrained(20 * time.Second)
	if dup := s.verify(); dup != 0 {
		t.Errorf("%d duplicates", dup)
	}
}

// The client retries on its own while Kafka is away. Losing the lock must end those retries as well.
func TestLosingTheLockSessionStopsRetries(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r := startRelay(t, s)
	s.write(4, 100, 5)
	s.waitDrained(20 * time.Second)

	kafkaLink.set(true, false)
	defer kafkaLink.set(false, false)
	s.write(4, 100, 5)
	time.Sleep(time.Second) // the batch is now inside the Kafka client
	release := s.takeLock()
	waitFor(t, "the relay to notice", 5*time.Second, func() bool { return !r.active(s) })
	kafkaLink.set(false, false)
	time.Sleep(7 * time.Second) // longer than the longest retry pause of the client
	if n := len(s.messages()); n != 100 {
		t.Errorf("%d messages, want 100: the client kept sending without the lock", n)
	}
	release()
	s.waitDrained(20 * time.Second)
	s.verify()
}

func TestKafkaUnreachableThenBack(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r := startRelay(t, s)
	var writers sync.WaitGroup
	writers.Go(func() { s.write(8, 4000, 20) })
	time.Sleep(300 * time.Millisecond)
	kafkaLink.set(true, false)
	defer kafkaLink.set(false, false)
	writers.Wait()
	s.write(8, 800, 20)
	time.Sleep(4 * time.Second)
	if s.unpublished() == 0 {
		t.Fatal("nothing is waiting: Kafka was not down")
	}
	if age, _ := r.metric("ecm_relay_oldest_unpublished_age_seconds", s); age < 3 {
		t.Errorf("oldest unpublished age is %v s after 4 s without Kafka", age)
	}
	kafkaLink.set(false, false)
	s.waitDrained(30 * time.Second)
	if dup := s.verify(); dup != 0 {
		t.Errorf("%d duplicates", dup)
	}
	waitFor(t, "age back to 0", 3*time.Second, func() bool {
		age, ok := r.metric("ecm_relay_oldest_unpublished_age_seconds", s)
		return ok && age == 0
	})
	if n, _ := r.metric("ecm_relay_blocked_aggregates", s); n != 0 {
		t.Errorf("an outage blocked %v aggregates", n)
	}
}

// Kafka stores the batch but the answer never arrives. The idempotent producer must not store it twice.
func TestLostAcknowledgementIsNotADuplicate(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	startRelay(t, s)
	s.write(4, 100, 5)
	s.waitDrained(20 * time.Second)
	kafkaLink.set(false, true)
	defer kafkaLink.set(false, false)
	s.write(4, 100, 5)
	waitFor(t, "Kafka to store the batch", 10*time.Second, func() bool { return len(s.messages()) > 100 })
	if s.unpublished() == 0 {
		t.Fatal("the acknowledgement was not lost")
	}
	kafkaLink.set(false, false)
	s.waitDrained(30 * time.Second)
	if dup := s.verify(); dup != 0 {
		t.Errorf("%d duplicates", dup)
	}
}

// The real broker is stopped and started by test/run.sh.
func TestBrokerStoppedThenStarted(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	startRelay(t, s)
	ask := func(what string) {
		check(t, os.WriteFile("../.run/kafka-"+what, nil, 0o644))
		waitFor(t, "kafka-"+what, 60*time.Second, func() bool {
			_, err := os.Stat("../.run/kafka-" + what)
			return os.IsNotExist(err)
		})
	}
	var writers sync.WaitGroup
	writers.Go(func() { s.write(8, 20000, 50) })
	time.Sleep(500 * time.Millisecond)
	ask("stop")
	writers.Wait()
	time.Sleep(3 * time.Second)
	if s.unpublished() == 0 {
		t.Fatal("nothing is waiting: the broker was not down")
	}
	ask("start")
	s.waitDrained(60 * time.Second)
	t.Logf("%d duplicates", s.verify())
}

func (s *testSource) wantBlocked(r *relay, want float64) {
	s.t.Helper()
	var got float64
	defer func() {
		if s.t.Failed() {
			s.t.Logf("blocked_aggregates = %v, want %v", got, want)
		}
	}()
	waitFor(s.t, "blocked_aggregates", 30*time.Second, func() bool {
		got, _ = r.metric("ecm_relay_blocked_aggregates", s)
		return got == want
	})
}

func TestWrongPrefixBlocksOnlyItsAggregate(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	good := s.Name + ".thing.changed"
	// The blocked rows fill several batches before the first healthy row.
	s.insert("foreign", "order.created", 1, 1)
	s.insert("foreign", good, 2, 5000)
	s.insert("lookalike", s.Name+"2.thing.changed", 1, 1)
	s.insert("lookalike", good, 2, 2)
	s.insert("healthy", good, 1, 50)
	r := startRelay(t, s)
	waitFor(t, "the healthy aggregate", 20*time.Second, func() bool {
		return s.count("SELECT count(*) FROM outbox WHERE aggregate_id = 'healthy' AND published_at IS NULL") == 0
	})
	s.wantBlocked(r, 2)
	time.Sleep(4 * time.Second) // several retries
	if got := s.keys(); len(got) != 1 || got["healthy"] != 50 {
		t.Errorf("messages per key %v, want only 50 for healthy", got)
	}
	if n := s.unpublished(); n != 5002 {
		t.Errorf("%d unpublished, want 5002", n)
	}
	if log := r.logs(); !strings.Contains(log, `"aggregate_id":"foreign"`) || !strings.Contains(log, `"level":"ERROR"`) {
		t.Error("no error in the log about the blocked aggregate")
	}
	// One is repaired, one is given up by an operator. Both ways must clear the alert.
	s.exec("UPDATE outbox SET published_at = now() WHERE aggregate_id = 'lookalike'")
	s.exec("UPDATE outbox SET type = $1 WHERE aggregate_id = 'foreign'", good)
	waitFor(t, "the repaired aggregate", 60*time.Second, func() bool { return s.unpublished() == 0 })
	s.wantBlocked(r, 0)
	s.exec("DELETE FROM outbox WHERE aggregate_id = 'lookalike'") // never sent, so verify must not expect it
	s.verify()
}

func TestManyBlockedAggregatesDoNotStarveTheRest(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
		SELECT gen_random_uuid(), 'order.created', 'bad-' || n, 1, '{}' FROM generate_series(1, 3500) n`)
	s.insert("healthy", s.Name+".x", 1, 10)
	r := startRelay(t, s)
	waitFor(t, "the healthy aggregate", 20*time.Second, func() bool {
		return s.count("SELECT count(*) FROM outbox WHERE aggregate_id = 'healthy' AND published_at IS NULL") == 0
	})
	s.wantBlocked(r, 3500)
	s.insert("healthy", s.Name+".x", 11, 20)
	waitFor(t, "new rows of the healthy aggregate", 5*time.Second, func() bool { return s.unpublished() == 3500 })
	if got := s.keys(); len(got) != 1 || got["healthy"] != 20 {
		t.Errorf("messages per key %v, want only 20 for healthy", got)
	}
}

func TestRejectedRowBlocksOnlyItsAggregate(t *testing.T) {
	s := newSource(t)
	s.createTopic("max.message.bytes", "20000")
	big := func(aggregate string, bytes int) { // random hex does not compress below the limit
		s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
			SELECT gen_random_uuid(), $1, $2, 2, jsonb_build_object('v', string_agg(md5(n::text), ''))
			FROM generate_series(1, $3::int / 32) n`, s.Name+".x", aggregate, bytes)
	}
	for _, a := range []string{"too-big-for-broker", "too-big-for-client"} {
		s.insert(a, s.Name+".x", 1, 1)
	}
	for n := range 30 { // neighbours in every partition, so they share a batch with the rejected row
		s.insert(fmt.Sprintf("healthy-%d", n), s.Name+".x", 1, 3)
	}
	big("too-big-for-broker", 50_000)
	big("too-big-for-client", 3_000_000)
	for _, a := range []string{"too-big-for-broker", "too-big-for-client"} {
		s.insert(a, s.Name+".x", 3, 5)
	}
	for n := range 30 {
		s.insert(fmt.Sprintf("healthy-%d", n), s.Name+".x", 4, 6)
	}
	r := startRelay(t, s)
	waitFor(t, "the healthy aggregates", 30*time.Second, func() bool {
		return s.count("SELECT count(*) FROM outbox WHERE aggregate_id LIKE 'healthy%' AND published_at IS NULL") == 0
	})
	s.wantBlocked(r, 2)
	got := s.keys()
	if got["too-big-for-broker"] != 1 || got["too-big-for-client"] != 1 || len(got) != 32 {
		t.Errorf("messages per key %v, want only version 1 of the two blocked aggregates", got)
	}
	if n := s.unpublished(); n != 8 {
		t.Errorf("%d unpublished, want 8", n)
	}
	if strings.Contains(r.logs(), `"aggregate_id":"healthy`) {
		t.Error("a healthy aggregate was blocked for a while because it shared a batch with the rejected row")
	}
	s.setTopicConfig("max.message.bytes", "1048588")
	waitFor(t, "the aggregate the broker accepts now", 60*time.Second, func() bool { return s.unpublished() == 4 })
	s.wantBlocked(r, 1)
	s.exec("DELETE FROM outbox WHERE published_at IS NULL") // the 3 MB one can never pass
	s.verify()
}

func TestBrokenSourceDoesNotStopTheOthers(t *testing.T) {
	down, up, noTopic, noFile := newSource(t), newSource(t), newSource(t), newSource(t)
	down.createTopic()
	up.createTopic()
	noFile.createTopic()
	check(t, os.Remove(noFile.dsnFile()))
	r := startRelay(t, down, up, noTopic, noFile)
	for _, s := range []*testSource{down, up} {
		s.write(4, 200, 5)
		s.waitDrained(20 * time.Second)
	}
	noTopic.write(4, 40, 5)

	db := down.Name + "_db"
	root, err := pgx.Connect(t.Context(), adminURL("postgres"))
	check(t, err)
	defer root.Close(context.Background())
	_, err = root.Exec(t.Context(), "ALTER DATABASE "+db+" CONNECTION LIMIT 0")
	check(t, err)
	_, err = root.Exec(t.Context(), "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND usename LIKE '%_relay'", db)
	check(t, err)
	down.admin.Exec(t.Context(), "SELECT 1")
	waitFor(t, "the broken source to be reported", 5*time.Second, func() bool { return !r.active(down) })
	down.write(4, 200, 5)
	for range 5 {
		up.write(4, 200, 5)
		up.waitDrained(3 * time.Second)
	}
	if down.unpublished() != 200 || r.active(down) || !r.active(up) {
		t.Errorf("down: %d unpublished active=%v, up: active=%v", down.unpublished(), r.active(down), r.active(up))
	}
	if n, _ := r.metric("ecm_relay_blocked_aggregates", noTopic); n != 0 {
		t.Errorf("a missing topic blocked %v aggregates; it is not the fault of a row", n)
	}

	_, err = root.Exec(t.Context(), "ALTER DATABASE "+db+" CONNECTION LIMIT -1")
	check(t, err)
	noTopic.createTopic()
	check(t, os.WriteFile(noFile.dsnFile(), []byte(pgURL(noFile.Name+"_relay", noFile.pass, noFile.Name+"_db")), 0o600))
	noFile.write(4, 40, 5)
	for _, s := range []*testSource{down, noTopic, noFile} {
		s.waitDrained(60 * time.Second)
		s.verify()
	}
	up.verify()
}

func TestStopMidDrainLeavesNoDuplicates(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
		SELECT gen_random_uuid(), $1, 'agg-' || (n - 1) % 100, (n - 1) / 100 + 1, '{}' FROM generate_series(1, 30000) n`, s.Name+".x")
	r := startRelay(t, s)
	waitFor(t, "the drain to start", 10*time.Second, func() bool { return s.unpublished() < 30000 })
	r.stop()
	if n := s.unpublished(); n == 0 {
		t.Fatal("everything was sent before the stop")
	}
	if s.locks() != 0 {
		t.Error("the lock is still held after a normal stop")
	}
	startRelay(t, s)
	s.waitDrained(30 * time.Second)
	if dup := s.verify(); dup != 0 {
		t.Errorf("%d duplicates after a normal stop", dup)
	}
}

// The stop arrives after Kafka confirmed the batch and before it is marked. See TestKilledBetweenSendAndMark.
func TestStopMarksWhatWasSent(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	s.write(4, 40, 10)
	tx, err := s.admin.Begin(t.Context())
	check(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "LOCK TABLE outbox IN SHARE MODE")
	check(t, err)
	r := startRelay(t, s)
	waitFor(t, "40 messages in Kafka", 20*time.Second, func() bool { return len(s.messages()) >= 40 })
	released := make(chan error, 1)
	time.AfterFunc(time.Second, func() { released <- tx.Rollback(context.Background()) })
	r.stop()
	check(t, <-released)
	if n := s.unpublished(); n != 0 {
		t.Errorf("%d rows were sent but not marked", n)
	}
}

// The stop arrives while the acknowledgement of a stored batch is still missing.
func TestStopWaitsForTheAcknowledgement(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r := startRelay(t, s)
	s.write(4, 40, 10)
	s.waitDrained(20 * time.Second)
	kafkaLink.set(false, true)
	defer kafkaLink.set(false, false)
	s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
		SELECT gen_random_uuid(), $1, 'new-' || n, 1, '{}' FROM generate_series(1, 40) n`, s.Name+".x")
	waitFor(t, "Kafka to store the batch", 10*time.Second, func() bool { return len(s.messages()) == 80 })
	time.AfterFunc(time.Second, func() { kafkaLink.set(false, false) })
	r.stop()
	if n := s.unpublished(); n != 0 {
		t.Errorf("%d rows were sent but not marked", n)
	}
	s.verify()
}

// Docker sends SIGKILL after 10 seconds. The relay must give up a hanging send before that.
func TestStopWhileKafkaIsDown(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	r := startRelay(t, s)
	waitFor(t, "active", 10*time.Second, func() bool { return r.active(s) })
	kafkaLink.set(true, false)
	defer kafkaLink.set(false, false)
	s.write(4, 100, 5)
	time.Sleep(time.Second)
	start := time.Now()
	r.stop()
	if took := time.Since(start); took > 9500*time.Millisecond {
		t.Errorf("stop took %s", took)
	}
	kafkaLink.set(false, false)
	startRelay(t, s)
	s.waitDrained(20 * time.Second)
	s.verify()
}

func TestHealthcheckCommand(t *testing.T) {
	s := newSource(t)
	r := startRelay(t, s)
	run := func() error {
		cmd := exec.Command(relayBin, "healthcheck")
		cmd.Env = []string{"HTTP_ADDR=" + r.addr}
		return cmd.Run()
	}
	waitFor(t, "healthy", 5*time.Second, func() bool { return run() == nil })
	r.kill()
	if run() == nil {
		t.Error("healthcheck passes without a relay")
	}
}

func TestRefusesATopicOfAnotherService(t *testing.T) {
	a := &testSource{t: t, Name: "catalog", Topic: "order.events", dsnDir: t.TempDir()}
	r := startRelay(t, a)
	select {
	case <-r.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the relay runs with source catalog and topic order.events")
	}
	if r.cmd.ProcessState.ExitCode() == 0 {
		t.Error("exit code 0")
	}
}

// Everything at once: two relays, writers, and random faults. Order and completeness must survive.
func TestRandomFaults(t *testing.T) {
	s := newSource(t)
	s.createTopic()
	relays := []*relay{startRelay(t, s), startRelay(t, s)}
	rng := rand.New(rand.NewSource(seed))
	var writers sync.WaitGroup
	stop := make(chan struct{})
	for w := range 8 {
		writers.Go(func() {
			rng := rand.New(rand.NewSource(seed + int64(w)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := s.event(context.Background(), rng, fmt.Sprintf("agg-%d", rng.Intn(30))); err != nil {
					t.Error(err)
					return
				}
				time.Sleep(time.Duration(rng.Intn(4)) * time.Millisecond)
			}
		})
	}
	defer kafkaLink.set(false, false)
	faults := map[string]int{}
	for end := time.Now().Add(60 * time.Second); time.Now().Before(end); {
		time.Sleep(time.Duration(200+rng.Intn(1200)) * time.Millisecond)
		n := rng.Intn(2)
		switch fault := []string{"kill", "kill", "kafka down", "ack lost", "sessions ended"}[rng.Intn(5)]; fault {
		case "kill":
			relays[n].kill()
			relays[n] = startRelay(t, s)
			faults[fault]++
		case "kafka down", "ack lost":
			kafkaLink.set(fault == "kafka down", fault == "ack lost")
			time.Sleep(time.Duration(200+rng.Intn(1500)) * time.Millisecond)
			kafkaLink.set(false, false)
			faults[fault]++
		case "sessions ended":
			s.exec("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND random() < 0.7", s.Name+"_relay")
			faults[fault]++
		}
	}
	close(stop)
	writers.Wait()
	s.waitDrained(60 * time.Second)
	dup := s.verify()
	t.Logf("%d events, faults %v, %d duplicates", s.count("SELECT count(*) FROM outbox"), faults, dup)
}
