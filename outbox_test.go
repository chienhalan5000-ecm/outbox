package outbox

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"
)

// The database comes from test/run.sh: the app role writes, the relay role reads.
func connect(t *testing.T, env string) *pgx.Conn {
	t.Helper()
	c, err := pgx.Connect(t.Context(), os.Getenv(env))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return c
}

func add(ctx context.Context, t *testing.T, tx pgx.Tx, e Event) {
	t.Helper()
	if err := Add(ctx, tx, e); err != nil {
		t.Fatal(err)
	}
}

func TestAddStoresTheEventWithItsTrace(t *testing.T) {
	app, relay := connect(t, "APP_DATABASE_URL"), connect(t, "RELAY_DATABASE_URL")
	const traceID, spanID = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	tid, _ := trace.TraceIDFromHex(traceID)
	sid, _ := trace.SpanIDFromHex(spanID)
	traced := trace.ContextWithSpanContext(t.Context(),
		trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled}))

	var id string
	if err := app.QueryRow(t.Context(), "SELECT gen_random_uuid()::text").Scan(&id); err != nil {
		t.Fatal(err)
	}
	tx, err := app.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	add(traced, t, tx, Event{Type: "writer.made", AggregateID: id, Version: 1, Payload: map[string]any{"name": "Áo \"dài\"", "price": 125000}})
	add(t.Context(), t, tx, Event{Type: "writer.made", AggregateID: id, Version: 1<<53 + 1, Payload: struct{}{}})
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	type row struct {
		Type, Name, Traceparent string
		Version, Price          int64
		IDVersion               int16
		Waiting                 bool
	}
	rows, err := relay.Query(t.Context(), `SELECT type, coalesce(payload->>'name', '') AS name, coalesce(traceparent, 'none') AS traceparent,
		version, coalesce((payload->>'price')::bigint, 0) AS price, uuid_extract_version(event_id) AS id_version,
		published_at IS NULL AS waiting
		FROM outbox WHERE aggregate_id = $1 ORDER BY id`, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByName[row])
	if err != nil {
		t.Fatal(err)
	}
	want := []row{
		{"writer.made", "Áo \"dài\"", "00-" + traceID + "-" + spanID + "-01", 1, 125000, 7, true},
		{"writer.made", "", "none", 1<<53 + 1, 0, 7, true},
	}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestAddRefusesAPayloadThatIsNoObject(t *testing.T) {
	tx, err := connect(t, "APP_DATABASE_URL").Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var empty map[string]any
	for _, payload := range []any{nil, empty, (*Event)(nil), []int{1}, "text"} {
		if err := Add(t.Context(), tx, Event{Type: "writer.made", AggregateID: "go", Version: 1, Payload: payload}); err == nil {
			t.Errorf("%#v was stored", payload)
		}
	}
}

func TestARollbackLeavesNoEvent(t *testing.T) {
	app, relay := connect(t, "APP_DATABASE_URL"), connect(t, "RELAY_DATABASE_URL")
	tx, err := app.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	add(t.Context(), t, tx, Event{Type: "writer.undone", AggregateID: "go", Version: 1, Payload: struct{}{}})
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	var n int
	err = relay.QueryRow(t.Context(), "SELECT count(*) FROM outbox WHERE type = 'writer.undone' AND aggregate_id = 'go'").Scan(&n)
	if err != nil || n != 0 {
		t.Errorf("%d events, error %v", n, err)
	}
}
