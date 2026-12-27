import { randomUUID } from 'node:crypto';
import { context, propagation } from '@opentelemetry/api';
import { sql, type Transaction } from 'kysely';

export type OutboxEvent = {
  /** Starts with `<svc>.`, or the relay does not send it. */
  type: string;
  /** The Kafka key: events of one aggregate stay in order. Take it from the stored row, not from the request. */
  aggregateId: string;
  version: number;
  payload: object;
};

/**
 * Stores an event that the relay sends to Kafka. Write the aggregate row first, in the same transaction: its row lock is
 * what makes the order of the events equal to the order of the versions.
 */
// oxlint-disable-next-line typescript/no-explicit-any -- any database that has the table, whatever its other tables are
export async function addToOutbox(transaction: Transaction<any>, event: OutboxEvent): Promise<void> {
  const headers: { traceparent?: string } = {};
  propagation.inject(context.active(), headers);
  // The app role may insert these six columns and may not read the table, so `returning` would fail.
  await sql`INSERT INTO outbox (event_id, type, aggregate_id, version, payload, traceparent)
    VALUES (${randomUUID()}, ${event.type}, ${event.aggregateId}, ${event.version}, ${JSON.stringify(event.payload)},
      ${headers.traceparent ?? null})`.execute(transaction);
}
