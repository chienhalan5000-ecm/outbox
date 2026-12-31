package main

import (
	"context"
	"errors"
	"fmt"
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

// event is what a service chooses about a row and the table can refuse.
type event struct {
	aggregate string
	version   int
}

// rowChecks are the constraints that came after the first migration. stepsBack is how many migrations to undo to be without it.
var rowChecks = []struct {
	name          string
	stepsBack     int
	refused, kept []event
}{
	// A consumer refuses an event with a version below 1, long after the service wrote it.
	{"outbox_version_check", 2, []event{{"a", -5}, {"a", 0}}, []event{{"a", 1}}},
	// The relay limits one read by the size of the payloads only: very long ids took all its memory, and it works for every service.
	// The last one has 200 characters in 600 bytes.
	{
		"outbox_aggregate_id_length", 1,
		[]event{{strings.Repeat("a", 201), 1}, {strings.Repeat("ế", 201), 1}},
		[]event{{strings.Repeat("a", 200), 1}, {strings.Repeat("ế", 200), 1}},
	},
}

func (e event) String() string {
	return fmt.Sprintf("version %d, aggregate_id of %d bytes", e.version, len(e.aggregate))
}

// addOn adds a row as if it were written some days from now, so that it lands in the partition of that day.
func (s *testSource) addOn(day int, e event) string {
	_, err := s.admin.Exec(context.Background(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, created_at)
		VALUES (gen_random_uuid(), 'x', $1, $2, '{}', now() + make_interval(days => $3))`, e.aggregate, e.version, day)
	return sqlState(err)
}

// tablesWith counts the tables with the constraint: outbox, its default partition and one per day.
func (s *testSource) tablesWith(constraint string) int {
	s.t.Helper()
	return s.count("SELECT count(*) FROM pg_constraint WHERE conname = $1 AND convalidated", constraint)
}

func (s *testSource) stepBack(n int) {
	s.t.Helper()
	for range n {
		if out, err := s.dbmate("rollback"); err != nil {
			s.t.Fatalf("rollback: %v\n%s", err, out)
		}
	}
}

func TestWrongRowsAreRefused(t *testing.T) {
	for _, c := range rowChecks {
		t.Run(c.name, func(t *testing.T) {
			s := newSource(t)
			add := func(e event) string {
				_, err := s.app.Exec(t.Context(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
					VALUES (gen_random_uuid(), 'x', $1, $2, '{}')`, e.aggregate, e.version)
				return sqlState(err)
			}
			for _, e := range c.refused {
				if got := add(e); got != checkViolation {
					t.Errorf("%s: got %q, want %q", e, got, checkViolation)
				}
			}
			for _, e := range c.kept {
				if got := add(e); got != "" {
					t.Errorf("%s: got %q, want it stored", e, got)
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
				for _, e := range c.refused {
					if got := s.addOn(d, e); got != checkViolation {
						t.Errorf("day +%d: %s: got %q, want %q", d, e, got, checkViolation)
					}
				}
				for _, e := range c.kept {
					if got := s.addOn(d, e); got != "" {
						t.Errorf("day +%d: %s: got %q, want it stored", d, e, got)
					}
				}
			}
			if n := s.tablesWith(c.name); n != 10 {
				t.Errorf("%d tables have the constraint, want outbox and its 9 partitions", n)
			}
		})
	}
}

func TestChecksGoUpAndDown(t *testing.T) {
	for _, c := range rowChecks {
		t.Run(c.name, func(t *testing.T) {
			s := newSource(t)
			s.stepBack(c.stepsBack)
			if n := s.tablesWith(c.name); n != 0 || !s.exists("outbox") {
				t.Fatalf("after %d steps back: %d constraints, outbox exists=%v", c.stepsBack, n, s.exists("outbox"))
			}

			// The table of the release before it, with a wrong row: the migration stops and changes nothing.
			wrong := c.refused[len(c.refused)-1]
			for _, e := range []event{wrong, c.kept[0]} {
				if got := s.addOn(0, e); got != "" {
					t.Fatalf("%s before the migration: %q", e, got)
				}
			}
			if out, err := s.dbmate("migrate"); err == nil || !strings.Contains(out, c.name) {
				t.Errorf("a wrong row did not stop the migration: %v\n%s", err, out)
			}
			if n, rows := s.tablesWith(c.name), s.count("SELECT count(*) FROM outbox"); n != 0 || rows != 2 {
				t.Errorf("after the refusal: %d constraints and %d rows, want 0 and 2", n, rows)
			}

			s.exec("DELETE FROM outbox WHERE aggregate_id = $1 AND version = $2", wrong.aggregate, wrong.version)
			s.migrate()
			if n, rows := s.tablesWith(c.name), s.count("SELECT count(*) FROM outbox"); n != 10 || rows != 1 {
				t.Errorf("after the migration: %d constraints and %d rows, want 10 and 1", n, rows)
			}

			s.stepBack(c.stepsBack)
			for s.exists("outbox") {
				s.stepBack(1)
			}
			s.migrate()
			if n := s.tablesWith(c.name); n != 10 {
				t.Errorf("on an empty database: %d constraints, want 10", n)
			}
		})
	}
}

// Every insert of the service queues behind a waiting migration, so it must give up soon and work when it runs again.
func TestChecksDoNotWaitLongForTheirLock(t *testing.T) {
	for _, c := range rowChecks {
		t.Run(c.name, func(t *testing.T) {
			s := newSource(t)
			ctx := t.Context()
			s.stepBack(c.stepsBack)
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
			if n := s.tablesWith(c.name); n != 10 {
				t.Errorf("%d constraints, want 10", n)
			}
		})
	}
}
