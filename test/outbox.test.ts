import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { readdirSync } from 'node:fs';
import { after, test } from 'node:test';
import { context, propagation, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { Kysely, PostgresDialect, type Transaction } from 'kysely';
import pg from 'pg';
import { outboxOf } from '@chienhalan5000-ecm/outbox'; // the built package, the way a service gets it

const addToOutbox = outboxOf('writer');

// What the tracing of nest-platform sets up in a service.
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
propagation.setGlobalPropagator(new W3CTraceContextPropagator());

// The database comes from test/run.sh: the app role writes, the relay role reads.
const app = new Kysely<object>({
  dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString: process.env['APP_DATABASE_URL'] }) }),
});
const relay = new pg.Pool({ connectionString: process.env['RELAY_DATABASE_URL'] });
after(() => Promise.all([app.destroy(), relay.end()]));

void test('stores the event with its trace', async () => {
  const aggregateId = randomUUID();
  const span = { traceId: '4bf92f3577b34da6a3ce929d0e0e4736', spanId: '00f067aa0ba902b7', traceFlags: 1 };
  const payload = { name: 'Áo "dài"', price: 125000 };
  await app.transaction().execute(async (transaction) => {
    await context.with(trace.setSpanContext(context.active(), span), () =>
      addToOutbox(transaction, { type: 'writer.made', aggregateId, version: 1, payload }),
    );
    await addToOutbox(transaction, { type: 'writer.made', aggregateId, version: 2, payload: {} });
  });
  const { rows } = await relay.query(
    `SELECT uuid_extract_version(event_id) AS id_version, type, version, payload, traceparent, published_at
      FROM outbox WHERE aggregate_id = $1 ORDER BY id`,
    [aggregateId],
  );
  const event = { id_version: 7, type: 'writer.made', published_at: null };
  assert.deepEqual(rows, [
    { ...event, version: '1', payload, traceparent: `00-${span.traceId}-${span.spanId}-01` },
    { ...event, version: '2', payload: {}, traceparent: null },
  ]);
});

// Never called: `tsc` in `npm run check` fails when one of these lines compiles.
export function refusedByTheCompiler(transaction: Transaction<object>): Promise<void>[] {
  const event = { aggregateId: '1', version: 1, payload: {} };
  return [
    // @ts-expect-error -- the name of another service
    addToOutbox(transaction, { ...event, type: 'writr.made' }),
    // @ts-expect-error -- no name of a service
    addToOutbox(transaction, { ...event, type: 'made' }),
    // @ts-expect-error -- any text
    addToOutbox(transaction, { ...event, type: String('writer.made') }),
    // @ts-expect-error -- a list is no JSON object
    addToOutbox(transaction, { ...event, type: 'writer.made', payload: [1] }),
    // @ts-expect-error -- JSON.stringify makes {} of a Map
    addToOutbox(transaction, { ...event, type: 'writer.made', payload: new Map([['a', 1]]) }),
  ];
}

void test('a rollback leaves no event', async () => {
  const aggregateId = randomUUID();
  const failed = app.transaction().execute(async (transaction) => {
    await addToOutbox(transaction, { type: 'writer.undone', aggregateId, version: 1, payload: {} });
    throw new Error('undo');
  });
  await assert.rejects(failed, /undo/);
  const { rowCount } = await relay.query('SELECT FROM outbox WHERE aggregate_id = $1', [aggregateId]);
  assert.equal(rowCount, 0);
});

void test('the package has the function, every migration and migrate.sh', () => {
  const [pack] = Object.values(
    JSON.parse(execFileSync('npm', ['pack', '--dry-run', '--json'], { encoding: 'utf8' })),
  ) as [{ files: { path: string }[] }];
  assert.deepEqual(
    pack.files.map((file) => file.path).toSorted(),
    [
      'README.md',
      'dist/index.d.ts',
      'dist/index.js',
      'migrate.sh',
      ...readdirSync('migrations').map((file) => `migrations/${file}`),
      'package.json',
    ].toSorted(),
  );
});
