<?php

namespace NormCache\Tests\Unit;

use Illuminate\Support\Facades\Event;
use NormCache\Database\QueryStatement;
use NormCache\Enums\ReadOutcome;
use NormCache\Events\QueryCacheHit;
use NormCache\Events\QueryCacheMiss;
use NormCache\Support\FailureReporter;
use NormCache\Support\QueryObserver;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\UnitTestCase;
use NormCache\Values\CacheConfig;
use NormCache\Values\PrimaryKeyMetadata;
use NormCache\Values\QueryPlan;
use NormCache\Values\TableIdentity;
use Psr\Log\NullLogger;

final class QueryObserverTest extends UnitTestCase
{
    public function test_query_outcomes_emit_their_full_event_payloads(): void
    {
        Event::fake([
            QueryCacheHit::class,
            QueryCacheMiss::class,
        ]);

        $observer = new QueryObserver(
            CacheConfig::fromArray([...config('normcache'), 'events' => true]),
            null,
            new FailureReporter(new NullLogger),
        );
        $table = TableIdentity::fromParts('sqlite', 'testing', '/tmp/test.sqlite', '', '', 'posts');
        $plan = QueryPlan::canonical($table, new PrimaryKeyMetadata('id', 'integer'));
        $query = Post::query()->toBase();
        $sql = 'select * from posts where id = ?';
        $bindings = [42];
        $statement = new QueryStatement(fn(): array => [$sql, $bindings]);

        $observer->read(ReadOutcome::HIT, $query, $plan, 'hit-hash', $statement);
        $observer->read(ReadOutcome::MISS, $query, $plan, 'miss-hash', $statement, 'corrupt_payload');

        Event::assertDispatched(
            QueryCacheHit::class,
            fn(QueryCacheHit $event): bool => $event->route === 'canonical'
                && $event->queryHash === 'hit-hash'
                && $event->tableHash === $table->hash
                && $event->sql === $sql
                && $event->bindings === $bindings
                && $event->reason === null,
        );
        Event::assertDispatched(
            QueryCacheMiss::class,
            fn(QueryCacheMiss $event): bool => $event->route === 'canonical'
                && $event->queryHash === 'miss-hash'
                && $event->tableHash === $table->hash
                && $event->sql === $sql
                && $event->bindings === $bindings
                && $event->reason === 'corrupt_payload',
        );
    }

    public function test_corrupt_payload_diagnostic_is_reported_at_most_once_per_scope_per_key(): void
    {
        Event::fake([QueryCacheMiss::class]);

        $observer = new QueryObserver(
            CacheConfig::fromArray([...config('normcache'), 'events' => true]),
            null,
            new FailureReporter(new NullLogger),
        );
        $table = TableIdentity::fromParts('sqlite', 'testing', '/tmp/test.sqlite', '', '', 'posts');
        $plan = QueryPlan::canonical($table, new PrimaryKeyMetadata('id', 'integer'));
        $query = Post::query()->toBase();
        $statement = new QueryStatement(static fn(): array => ['select * from posts', []]);

        // Same corrupted key observed twice (e.g. a concurrent request racing the
        // same still-corrupt payload) must only be reported once.
        $observer->read(ReadOutcome::MISS, $query, $plan, 'hash-a', $statement, 'corrupt_payload');
        $observer->read(ReadOutcome::MISS, $query, $plan, 'hash-a', $statement, 'corrupt_payload');

        // A different corrupted key is a distinct occurrence and must still report.
        $observer->read(ReadOutcome::MISS, $query, $plan, 'hash-b', $statement, 'corrupt_payload');

        // Dedup is specific to corrupt_payload; ordinary misses are unaffected.
        $observer->read(ReadOutcome::MISS, $query, $plan, 'hash-c', $statement);
        $observer->read(ReadOutcome::MISS, $query, $plan, 'hash-c', $statement);

        Event::assertDispatchedTimes(QueryCacheMiss::class, 4);
    }
}
