package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func sqlState(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func day(offset int) string { return time.Now().UTC().AddDate(0, 0, offset).Format("20060102") }

// addPartition creates the partition of a past day with one row, the way it would look after some weeks.
func (s *testSource) addPartition(offset int, published bool) string {
	s.t.Helper()
	from := time.Now().UTC().AddDate(0, 0, offset).Truncate(24 * time.Hour)
	name := "outbox_p" + from.Format("20060102")
	s.exec("SET timezone = 'UTC'; CREATE TABLE " + name + " PARTITION OF outbox FOR VALUES FROM ('" +
		from.Format(time.RFC3339) + "') TO ('" + from.AddDate(0, 0, 1).Format(time.RFC3339) + "'); ALTER TABLE " +
		name + " OWNER TO " + s.Name + "_migrate")
	s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at, published_at)
		VALUES (gen_random_uuid(), 'x', $1, 1, '{}', $2, CASE WHEN $3 THEN now() END)`, name, from.Add(time.Hour), published)
	return name
}

func (s *testSource) exists(table string) bool {
	return s.count("SELECT count(*) FROM pg_class WHERE relname = $1", table) == 1
}

func maintain(t *testing.T, c *pgx.Conn) map[string]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := c.Query(ctx, "SELECT partition_name, action FROM outbox_maintain()")
	check(t, err)
	got := map[string]string{}
	var name, action string
	_, err = pgx.ForEachRow(rows, []any{&name, &action}, func() error { got[name] = action; return nil })
	check(t, err)
	return got
}

func TestRolesCanOnlyDoTheirPart(t *testing.T) {
	s := newSource(t)
	ctx := t.Context()
	insert := `INSERT INTO outbox (event_id, type, aggregate_id, version, payload) VALUES (gen_random_uuid(), 'x', 'a', 1, '{}')`
	today := "outbox_p" + day(0)
	const denied = "42501"
	for _, c := range []struct{ role, sql, want string }{
		{"app", insert, ""},
		{"app", `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, published_at) VALUES (gen_random_uuid(), 'x', 'a', 1, '{}', now())`, denied},
		{"app", `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at) VALUES (gen_random_uuid(), 'x', 'a', 1, '{}', now())`, denied},
		{"app", "SELECT * FROM outbox", denied},
		{"app", "DELETE FROM outbox", denied},
		{"app", "DELETE FROM " + today, denied},
		{"app", "TRUNCATE " + today, denied},
		{"app", "UPDATE outbox_default SET published_at = now()", denied},
		{"app", "SELECT * FROM outbox_maintain()", denied},
		{"app", "SELECT * FROM outbox_migrations", denied},
		{"app", "INSERT INTO outbox_migrations VALUES ('1')", denied},
		{"relay", "SELECT * FROM outbox", ""},
		{"relay", "UPDATE outbox SET published_at = now() WHERE id = 1", ""},
		{"relay", "UPDATE outbox SET payload = '{}'", denied},
		{"relay", insert, denied},
		{"relay", "DELETE FROM outbox", denied},
		{"relay", "DROP TABLE " + today, denied},
		{"relay", "SELECT * FROM customers", denied},
		{"relay", "SELECT * FROM outbox_migrations", denied},
		{"relay", "SELECT * FROM aggregates", denied},
		{"relay", "CREATE TABLE mine (id int)", denied},
		{"relay", "SELECT * FROM outbox_maintain()", ""},
	} {
		conn := s.connect(c.role)
		_, err := conn.Exec(ctx, c.sql)
		if got := sqlState(err); got != c.want {
			t.Errorf("%s: %s: got %q, want %q", c.role, c.sql, got, c.want)
		}
		conn.Close(ctx)
	}
}

func TestMaintainCreatesComingDays(t *testing.T) {
	s := newSource(t)
	for d := range 8 {
		if !s.exists("outbox_p" + day(d)) {
			t.Errorf("no partition for day +%d", d)
		}
	}
	s.insert("a", s.Name+".x", 1, 1)
	if n := s.count("SELECT count(*) FROM outbox_p" + day(0)); n != 1 {
		t.Errorf("today's partition has %d rows, want 1", n)
	}
	s.exec("DROP TABLE outbox_p" + day(7))
	relay := s.connect("relay")
	defer relay.Close(t.Context())
	if got := maintain(t, relay); len(got) != 1 || got["outbox_p"+day(7)] != "created" {
		t.Errorf("got %v, want only day +7 created", got)
	}
	if got := maintain(t, relay); len(got) != 0 {
		t.Errorf("second run did %v, want nothing", got)
	}
}

func TestMaintainNeverDropsUnpublishedRows(t *testing.T) {
	s := newSource(t)
	relay := s.connect("relay")
	defer relay.Close(t.Context())
	pending, done, recent := s.addPartition(-10, false), s.addPartition(-9, true), s.addPartition(-7, true)

	got := maintain(t, relay)
	if got[pending] != "kept_unpublished" || got[done] != "dropped" || len(got) != 2 {
		t.Errorf("got %v", got)
	}
	if !s.exists(pending) || s.exists(done) || !s.exists(recent) {
		t.Errorf("exists: pending=%v done=%v recent=%v, want true false true", s.exists(pending), s.exists(done), s.exists(recent))
	}
	s.exec("UPDATE outbox SET published_at = now()")
	if got := maintain(t, relay); got[pending] != "dropped" {
		t.Errorf("got %v, want %s dropped once its row is published", got, pending)
	}
}

// A transaction that has written to the old partition but not committed must win against the drop, and the
// drop must not queue behind it for long, because every insert of the service would queue behind the drop.
func TestMaintainGivesUpWhenThePartitionIsInUse(t *testing.T) {
	s := newSource(t)
	ctx := t.Context()
	old := s.addPartition(-9, true)
	tx, err := s.admin.Begin(ctx)
	check(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at)
		VALUES (gen_random_uuid(), 'x', 'late', 1, '{}', now() - interval '9 days')`)
	check(t, err)

	relay := s.connect("relay")
	defer relay.Close(ctx)
	start := time.Now()
	got := maintain(t, relay)
	if took := time.Since(start); took > time.Second {
		t.Errorf("maintenance waited %s", took)
	}
	if got[old] != "busy" {
		t.Errorf("got %v, want busy", got)
	}
	check(t, tx.Commit(ctx))
	if got := maintain(t, relay); got[old] != "kept_unpublished" {
		t.Errorf("got %v, want the late row to keep the partition", got)
	}
}

// The row is committed while the drop waits for its lock: the check before the lock said "all published".
func TestMaintainLooksAgainAfterTheLock(t *testing.T) {
	s := newSource(t)
	ctx := t.Context()
	old := s.addPartition(-9, true)
	relay := s.connect("relay")
	defer relay.Close(ctx)
	tx, err := s.admin.Begin(ctx)
	check(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at)
		VALUES (gen_random_uuid(), 'x', 'late', 1, '{}', now() - interval '9 days')`)
	check(t, err)
	committed := make(chan error, 1)
	go func() {
		for s.count("SELECT count(*) FROM pg_locks WHERE NOT granted AND mode = 'AccessExclusiveLock'") == 0 {
		}
		committed <- tx.Commit(context.Background())
	}()
	got := maintain(t, relay)
	check(t, <-committed)
	if got[old] != "kept_unpublished" || !s.exists(old) {
		t.Errorf("got %v, exists=%v, want the partition kept", got, s.exists(old))
	}
}

// An old snapshot could hide a row that was committed before the drop got its lock.
func TestMaintainNeedsReadCommitted(t *testing.T) {
	s := newSource(t)
	relay := s.connect("relay")
	defer relay.Close(t.Context())
	_, err := relay.Exec(t.Context(), "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT * FROM outbox_maintain()")
	if err == nil || !strings.Contains(err.Error(), "read committed") {
		t.Errorf("got %v, want a refusal", err)
	}
}

// If maintenance has not run for a week the service must still be able to write.
func TestInsertWorksWithoutAPartitionForToday(t *testing.T) {
	s := newSource(t)
	s.exec("DROP TABLE outbox_p" + day(0))
	s.insert("a", s.Name+".x", 1, 1)
	relay := s.connect("relay")
	defer relay.Close(t.Context())
	if got := maintain(t, relay); got["outbox_p"+day(0)] != "in_default" {
		t.Errorf("got %v, want today reported as in_default", got)
	}
	s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at, published_at) VALUES
		(gen_random_uuid(), 'x', 'old-done', 1, '{}', now() - interval '20 days', now()),
		(gen_random_uuid(), 'x', 'old-pending', 1, '{}', now() - interval '20 days', NULL)`)
	maintain(t, relay)
	if n := s.count("SELECT count(*) FROM outbox_default WHERE aggregate_id = 'old-done'"); n != 0 {
		t.Errorf("old published row still in the default partition")
	}
	if n := s.count("SELECT count(*) FROM outbox_default"); n != 2 {
		t.Errorf("default partition has %d rows, want the 2 unpublished ones", n)
	}
}

const checkViolation = "23514"

// addVersion adds a row as if it were written some days from now, so that it lands in the partition of that day.
func (s *testSource) addVersion(version, day int) string {
	_, err := s.admin.Exec(context.Background(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at)
		VALUES (gen_random_uuid(), 'x', 'v', $1, '{}', now() + make_interval(days => $2))`, version, day)
	return sqlState(err)
}

// versionChecks counts the tables with the constraint: outbox, its default partition and one per day.
func (s *testSource) versionChecks() int {
	s.t.Helper()
	return s.count("SELECT count(*) FROM pg_constraint WHERE conname = 'outbox_version_check' AND convalidated")
}

// A consumer refuses an event with a version below 1, long after the service wrote it.
func TestVersionBelowOneIsRefused(t *testing.T) {
	s := newSource(t)
	for version, want := range map[int]string{-5: checkViolation, 0: checkViolation, 1: ""} {
		_, err := s.app.Exec(t.Context(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
			VALUES (gen_random_uuid(), 'x', 'a', $1, '{}')`, version)
		if got := sqlState(err); got != want {
			t.Errorf("version %d: got %q, want %q", version, got, want)
		}
	}

	s.exec("DROP TABLE outbox_p" + day(7))
	relay := s.connect("relay")
	defer relay.Close(t.Context())
	if got := maintain(t, relay); got["outbox_p"+day(7)] != "created" {
		t.Fatalf("got %v, want day +7 created", got)
	}
	const inDefault = 30
	for _, d := range []int{0, 7, inDefault} {
		if got := s.addVersion(0, d); got != checkViolation {
			t.Errorf("day +%d: version 0: got %q, want %q", d, got, checkViolation)
		}
		if got := s.addVersion(1, d); got != "" {
			t.Errorf("day +%d: version 1: got %q, want it stored", d, got)
		}
	}
	if n := s.versionChecks(); n != 10 {
		t.Errorf("%d tables have the constraint, want outbox and its 9 partitions", n)
	}
}

func TestVersionCheckGoesUpAndDown(t *testing.T) {
	s := newSource(t)
	down := func() {
		t.Helper()
		if out, err := s.dbmate("rollback"); err != nil {
			t.Fatalf("rollback: %v\n%s", err, out)
		}
	}
	down()
	if n := s.versionChecks(); n != 0 || !s.exists("outbox") {
		t.Fatalf("after one step back: %d constraints, outbox exists=%v", n, s.exists("outbox"))
	}

	// The table of the last release, with a wrong row: the migration stops and changes nothing.
	for _, version := range []int{0, 1} {
		if got := s.addVersion(version, 0); got != "" {
			t.Fatalf("version %d before the migration: %q", version, got)
		}
	}
	if out, err := s.dbmate("migrate"); err == nil || !strings.Contains(out, "outbox_version_check") {
		t.Errorf("a wrong row did not stop the migration: %v\n%s", err, out)
	}
	if n, rows := s.versionChecks(), s.count("SELECT count(*) FROM outbox"); n != 0 || rows != 2 {
		t.Errorf("after the refusal: %d constraints and %d rows, want 0 and 2", n, rows)
	}

	s.exec("DELETE FROM outbox WHERE version < 1")
	s.migrate()
	if n, rows := s.versionChecks(), s.count("SELECT count(*) FROM outbox"); n != 10 || rows != 1 {
		t.Errorf("after the migration: %d constraints and %d rows, want 10 and 1", n, rows)
	}

	down()
	down()
	if s.exists("outbox") {
		t.Error("outbox is still there after all steps back")
	}
	s.migrate()
	if n := s.versionChecks(); n != 10 {
		t.Errorf("on an empty database: %d constraints, want 10", n)
	}
}

// Every insert of the service queues behind a waiting migration, so it must give up soon and work when it runs again.
func TestVersionCheckDoesNotWaitLongForItsLock(t *testing.T) {
	s := newSource(t)
	ctx := t.Context()
	if out, err := s.dbmate("rollback"); err != nil {
		t.Fatalf("rollback: %v\n%s", err, out)
	}
	tx, err := s.app.Begin(ctx)
	check(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, `INSERT INTO outbox (event_id, type, aggregate_id, version, payload) VALUES (gen_random_uuid(), 'x', 'a', 1, '{}')`)
	check(t, err)

	// Without a limit the migration would wait for ever, and so would this test.
	giveUp := time.AfterFunc(15*time.Second, func() { tx.Rollback(context.Background()) })
	start := time.Now()
	out, err := s.dbmate("migrate")
	took := time.Since(start)
	giveUp.Stop()
	if err == nil || !strings.Contains(out, "lock timeout") || took < 4*time.Second || took > 10*time.Second {
		t.Fatalf("after %s: %v\n%s\nwant a lock timeout after 5 s", took, err, out)
	}
	check(t, tx.Commit(ctx))
	s.migrate()
	if n := s.versionChecks(); n != 10 {
		t.Errorf("%d constraints, want 10", n)
	}
}
