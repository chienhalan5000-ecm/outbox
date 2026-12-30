// Package outbox stores the events that the relay sends to Kafka.
package outbox

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/propagation"
)

// Event is one message for other services.
type Event struct {
	Type        string // starts with "<svc>.", or the relay does not send it
	AggregateID string // the Kafka key: events of one aggregate stay in order. Take it from the stored row, not from the request
	Version     int64
	Payload     any // anything that encoding/json turns into an object; Add refuses the rest, a nil map or pointer too
}

// Add stores an event. Write the aggregate row first, in the same transaction: its row lock is what makes the order of the
// events equal to the order of the versions.
func Add(ctx context.Context, tx pgx.Tx, e Event) error {
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return err
	}
	if payload[0] != '{' {
		return errors.New("outbox: the payload is not a JSON object")
	}
	trace := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, trace)
	// The app role may insert these six columns and read nothing back, so RETURNING would fail.
	_, err = tx.Exec(ctx, `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, traceparent)
		VALUES (uuidv7(), $1, $2, $3, $4, NULLIF($5, ''))`,
		e.Type, e.AggregateID, e.Version, payload, trace["traceparent"])
	return err
}
