<?php

namespace Ecm\Outbox\Test;

use Ecm\Outbox\Outbox;
use Illuminate\Container\Container;
use Illuminate\Database\Capsule\Manager;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Str;
use LogicException;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\TraceFlags;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class OutboxTest extends TestCase
{
    /** The database comes from test/run.sh: the app role writes, the relay role reads. */
    protected function setUp(): void
    {
        $container = new Container;
        $manager = new Manager($container);
        $manager->addConnection(['driver' => 'pgsql', 'url' => getenv('APP_DATABASE_URL')]);
        $manager->addConnection(['driver' => 'pgsql', 'url' => getenv('RELAY_DATABASE_URL')], 'relay');
        $container->instance('db', $manager->getDatabaseManager());
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($container); // @phpstan-ignore argument.type (only the container is needed)
    }

    /** @return list<array<string, mixed>> */
    private function stored(string $aggregateId): array
    {
        return array_values(array_map(fn (object $row) => (array) $row, DB::connection('relay')->select(
            'SELECT uuid_extract_version(event_id) AS id_version, type, version, payload::text, traceparent, published_at
                FROM outbox WHERE aggregate_id = ? ORDER BY id',
            [$aggregateId],
        )));
    }

    public function test_it_stores_the_event_with_its_trace(): void
    {
        $id = (string) Str::uuid();
        DB::transaction(function () use ($id) {
            $span = SpanContext::create('4bf92f3577b34da6a3ce929d0e0e4736', '00f067aa0ba902b7', TraceFlags::SAMPLED);
            $scope = Span::wrap($span)->activate();
            Outbox::add('writer.made', $id, 1, ['name' => 'Áo "dài"', 'price' => 125000]);
            $scope->detach();
            Outbox::add('writer.made', $id, 2, []);
        });

        $event = ['id_version' => 7, 'type' => 'writer.made', 'published_at' => null];
        $this->assertEquals([
            $event + ['version' => 1, 'payload' => '{"name": "Áo \"dài\"", "price": 125000}',
                'traceparent' => '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'],
            $event + ['version' => 2, 'payload' => '{}', 'traceparent' => null],
        ], $this->stored($id));
    }

    public function test_a_rollback_leaves_no_event(): void
    {
        $id = (string) Str::uuid();
        try {
            DB::transaction(function () use ($id) {
                Outbox::add('writer.undone', $id, 1, []);
                throw new RuntimeException('undo');
            });
        } catch (RuntimeException) {
        }
        $this->assertSame([], $this->stored($id));
    }

    public function test_it_refuses_an_event_outside_a_transaction(): void
    {
        $this->expectException(LogicException::class);
        Outbox::add('writer.made', 'php', 1, []);
    }
}
