import { context, propagation } from '@opentelemetry/api';
import { sql, type Transaction } from 'kysely';

type Json = string | number | boolean | null | readonly Json[] | JsonObject;
export type JsonObject = { [key: string]: Json | undefined };

export type OutboxEvent<Service extends string> = {
  type: `${Service}.${string}`;
  /** The Kafka key: events of one aggregate stay in order. Take it from the stored row, not from the request. */
  aggregateId: string;
  version: number;
  payload: JsonObject;
};

/**
 * The write function of one service. `service` is only for the compiler: it refuses an event type that does not start with
 * `<service>.`, because the relay would not send it.
 */
export function outboxOf<Service extends string>(_service: Service) {
  /**
   * Stores an event that the relay sends to Kafka. Write the aggregate row first, in the same transaction: its row lock is
   * what makes the order of the events equal to the order of the versions.
   */
  // oxlint-disable-next-line typescript/no-explicit-any -- any database that has the table, whatever its other tables are
  return async function addToOutbox(transaction: Transaction<any>, event: OutboxEvent<Service>): Promise<void> {
    const headers: { traceparent?: string } = {};
    propagation.inject(context.active(), headers);
    // The app role may insert these six columns and may not read the table, so `returning` would fail.
    await sql`INSERT INTO outbox (event_id, type, aggregate_id, version, payload, traceparent)
      VALUES (uuidv7(), ${event.type}, ${event.aggregateId}, ${event.version}, ${JSON.stringify(event.payload)},
        ${headers.traceparent ?? null})`.execute(transaction);
  };
}
