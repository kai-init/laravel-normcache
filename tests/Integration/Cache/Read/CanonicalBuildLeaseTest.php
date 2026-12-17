<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Database\Events\QueryExecuted;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use NormCache\Cache\CacheRuntime;
use NormCache\Cache\QueryEntryRepository;
use NormCache\Cache\QueryHashResolver;
use NormCache\Planning\QueryPlanner;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\RedisScripts;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Values\PrimaryKeyMetadata;
use NormCache\Values\QueryPlan;

final class CanonicalBuildLeaseTest extends TestCase
{
    public function test_clean_canonical_miss_claims_once_then_warms_direct_row_reads(): void
    {
        $author = Author::query()->create(['name' => 'Lease author']);
        $id = RawPost::query()->toBase()->insertGetId([
            'title' => 'Lease post', 'views' => 1, 'published' => true,
            'author_id' => $author->getKey(), 'created_at' => now(), 'updated_at' => now(),
        ]);
        $query = RawPost::query()->toBase()->where('title', 'Lease post');
        DB::flushQueryLog();
        DB::enableQueryLog();
        $query->get();
        $coldQueries = DB::getQueryLog();
        DB::disableQueryLog();

        $this->assertCount(2, $coldQueries);

        $this->assertSame([], $this->cacheKeysMatching(':build:q:'));

        DB::flushQueryLog();
        DB::enableQueryLog();
        $query->get();
        DB::disableQueryLog();
        $this->assertSame([], DB::getQueryLog());
        $this->assertSame([], $this->cacheKeysMatching(':build:q:'));

        DB::flushQueryLog();
        DB::enableQueryLog();
        $row = RawPost::query()->toBase()->where('id', $id)->first();
        DB::disableQueryLog();

        $this->assertSame('Lease post', $row?->title);
        $this->assertSame([], DB::getQueryLog());
    }

    public function test_corrupt_membership_uses_the_existing_rebuild_fallback(): void
    {
        $author = Author::query()->create(['name' => 'Corrupt lease author']);
        RawPost::query()->toBase()->insert([
            'title' => 'Corrupt lease post', 'views' => 1, 'published' => true,
            'author_id' => $author->getKey(), 'created_at' => now(), 'updated_at' => now(),
        ]);
        $query = fn() => RawPost::query()->toBase()->where('title', 'Corrupt lease post')->get();
        $query();
        $entry = $this->cacheQueryKeysWithField('m')[0];
        $this->writeCacheField($entry, 'm', 'not-a-membership');

        DB::flushQueryLog();
        DB::enableQueryLog();
        $actual = $query();
        $sql = DB::getQueryLog();
        DB::disableQueryLog();

        $this->assertSame(['Corrupt lease post'], $actual->pluck('title')->all());
        $this->assertNotSame([], $sql);
        $this->assertNotSame('not-a-membership', $this->cacheStore()->readHashField($entry, 'm'));
        $this->assertSame([], $this->cacheKeysMatching(':build:q:'));
        $this->assertWarmCacheHit($query);
    }

    public function test_fused_miss_claim_protocol_reports_owner_waiter_and_retry(): void
    {
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'authors');
        $this->assertNotNull($table);
        $keys = $this->cacheKeys();
        $version = $keys->version($table);
        $generation = $keys->generation($table);
        $prefix = $keys->tablePrefix($table);
        $hash = 'lease-protocol';
        $build = $keys->queryBuild($table, '0', 'n', $hash);
        $token = str_repeat('a', 32);

        $plain = $this->cacheStore()->fetchTableQuery($version, $generation, $prefix, 'n', $hash);
        $this->assertSame('miss', $plain[0]);
        $this->assertSame('0', $plain[1]);
        $this->assertSame('0', $plain[2]);
        $this->assertNull($this->cacheStore()->getRaw($build));

        $owner = $this->cacheStore()->fetchTableQuery($version, $generation, $prefix, 'n', $hash, $token, 30);
        $this->assertSame('miss', $owner[0]);
        $this->assertSame('0', $owner[1]);
        $this->assertSame('0', $owner[2]);
        $this->assertSame(1, (int) $owner[4]);
        $this->assertSame($token, $owner[5]);

        $waiter = $this->cacheStore()->fetchTableQuery($version, $generation, $prefix, 'n', $hash, str_repeat('b', 32), 30);
        $this->assertSame('miss', $waiter[0]);
        $this->assertSame('0', $waiter[1]);
        $this->assertSame('0', $waiter[2]);
        $this->assertSame(0, (int) $waiter[4]);
        $this->assertSame($token, $waiter[5]);
        $this->assertSame($token, $this->cacheStore()->getRaw($build));

        $retry = $this->cacheStore()->fetchTableQuery($version, $generation, $prefix, 'n', $hash, $token, 30);
        $this->assertSame('miss', $retry[0]);
        $this->assertSame('0', $retry[1]);
        $this->assertSame('0', $retry[2]);
        $this->assertSame(1, (int) $retry[4]);
        $this->assertSame($token, $retry[5]);
    }

    public function test_engine_retry_after_owner_release_does_not_claim_again(): void
    {
        $author = Author::query()->create(['name' => 'Waiter owner']);
        $id = RawPost::query()->toBase()->insertGetId([
            'title' => 'Waiter post', 'views' => 1, 'published' => true,
            'author_id' => $author->getKey(), 'created_at' => now(), 'updated_at' => now(),
        ]);
        $query = fn() => RawPost::query()->toBase()->where('title', 'Waiter post')->get();
        $query();
        $entry = $this->cacheQueryKeysWithField('m')[0];
        preg_match('/:q:(u):(.+)$/', $entry, $match);
        $this->assertCount(3, $match);
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'posts');
        $this->assertNotNull($table);
        $keys = $this->cacheKeys();
        $hash = $match[2];
        $version = $this->cacheStore()->readHashField($entry, 'v');
        $buildKey = $keys->queryBuild($table, $version, 'u', $hash);
        $ownerToken = str_repeat('c', 32);
        $this->claimBuildForTest($buildKey, $ownerToken, 20);
        $this->deleteCacheKeys($entry);
        $queryBuilder = RawPost::query()->toBase()->where('title', 'Waiter post');
        $plan = app(QueryPlanner::class)->plan($queryBuilder);
        $cached = app(QueryEntryRepository::class)->read($queryBuilder, $plan, 'u', new QueryHashResolver(static fn(): string => $hash), claim: true);
        $this->assertNotNull($cached->lease);
        $this->assertFalse($cached->lease->owner);
        $this->assertSame($ownerToken, $cached->lease->token);
        $this->assertSame($keys->wake($table, 'q', $hash, $ownerToken), $cached->lease->wakeKey);
        $connection = Redis::connection('normcache-test');
        $connection->setEventDispatcher($this->app->make('events'));
        $released = false;
        $connection->listen(function (CommandExecuted $event) use (&$released, $buildKey, $ownerToken, $keys, $table, $hash): void {
            if (!$released && strtolower($event->command) === 'brpop') {
                $released = true;
                $this->cacheStore()->releaseBuilding(
                    $buildKey,
                    $keys->wake($table, 'q', $hash, $ownerToken),
                    $ownerToken,
                );
            }
        });

        try {
            $result = $query();
        } finally {
            $connection->unsetEventDispatcher();
        }

        $this->assertTrue($released);
        $this->assertSame(['Waiter post'], $result->pluck('title')->all());
        $this->assertNull($this->cacheStore()->getRaw($buildKey));
    }

    public function test_resolution_exception_releases_without_waking_the_uncontended_fused_owner(): void
    {
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'posts');
        $this->assertNotNull($table);
        $keys = $this->cacheKeys();
        $version = $this->cacheStore()->getRaw($keys->version($table)) ?? '0';
        $namespace = 'g' . str_repeat('a', 32);
        $buildKey = $keys->queryBuild($table, $version, $namespace, 'throwing-resolution');
        $plan = QueryPlan::canonical($table, new PrimaryKeyMetadata('id', PrimaryKeyMetadata::INTEGER));
        $repository = $this->app->make(QueryEntryRepository::class);
        $this->app->make(CacheRuntime::class)->epoch();
        $connection = Redis::connection('normcache-test');
        $connection->setEventDispatcher($this->app->make('events'));
        $thrown = false;
        $owner = null;
        $connection->listen(function (CommandExecuted $event) use (&$thrown, &$owner, $buildKey): void {
            if (!$thrown && in_array(strtolower($event->command), ['mget', 'pipeline'], true)) {
                $thrown = true;
                $owner = $this->cacheStore()->getRaw($buildKey);
                throw new \Error('resolution failed');
            }
        });

        try {
            $repository->read(
                RawPost::query()->toBase(),
                $plan,
                $namespace,
                new QueryHashResolver(static fn(): string => 'throwing-resolution'),
                claim: true,
            );
            $this->fail('Expected state resolution to throw.');
        } catch (\Error $exception) {
            $this->assertSame('resolution failed', $exception->getMessage());
        } finally {
            $connection->unsetEventDispatcher();
        }

        $this->assertTrue($thrown);
        $this->assertIsString($owner);
        $this->assertSame(32, strlen($owner));
        $this->assertNull($this->cacheStore()->getRaw($buildKey));
        $this->assertFalse($this->cacheStore()->brpop($keys->wake($table, 'q', 'throwing-resolution', $owner), 0.1));
    }

    public function test_canonical_pre_lua_rejection_releases_without_waking_the_uncontended_owner(): void
    {
        $query = Author::query()->toBase()->where('name', 'canonical-pre-lua')->limit(1);
        $table = app(TableIdentityResolver::class)->resolve($query->getConnection(), 'authors');
        $this->assertNotNull($table);
        $plan = app(QueryPlanner::class)->plan($query);
        $this->assertTrue($plan->isCanonical());
        $hash = 'canonical-pre-lua';
        $repository = app(QueryEntryRepository::class);
        $read = $repository->read($query, $plan, 'u', new QueryHashResolver(static fn(): string => $hash), claim: true);
        $this->assertNotNull($read->lease);
        $this->assertTrue($read->lease->owner);

        $row = new \stdClass;
        $row->id = 987654;
        $row->name = 'canonical-pre-lua';
        $stream = fopen('php://memory', 'r+');

        try {
            $row->resource = $stream;
            $published = $repository->publish(
                $query,
                $plan,
                $read->state,
                [$row],
                $read->lease,
            );
        } finally {
            fclose($stream);
        }

        $this->assertFalse($published);
        $this->assertNull($this->cacheStore()->readHashField($read->state->key, 'm'));
        $this->assertNull($this->cacheStore()->readHashField($read->state->key, 'r'));
        $this->assertNull($this->cacheStore()->getRaw($read->lease->buildingKey));
        $this->assertSame(
            0,
            Redis::connection('normcache-test')->llen($read->lease->wakeKey),
        );
    }

    public function test_canonical_lua_version_guard_rejection_releases_without_waking_the_uncontended_owner(): void
    {
        $name = 'canonical-version-guard-' . bin2hex(random_bytes(8));
        Author::query()->create(['name' => $name]);
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'authors');
        $this->assertNotNull($table);
        $keys = $this->cacheKeys();
        $buildKey = null;
        $wakeKey = null;
        $oldEntryKey = null;
        $selectCount = 0;
        $releaseOnlyCalls = 0;
        $normalPublicationCalls = 0;
        $redisConnection = Redis::connection('normcache-test');
        $isPhpRedis = $redisConnection instanceof PhpRedisConnection;
        $redisConnection->setEventDispatcher($this->app->make('events'));

        if (!$isPhpRedis) {
            $scriptSha = sha1(RedisScripts::get('publish_versioned_entries'));
            $redisConnection->listen(function (CommandExecuted $event) use (
                &$releaseOnlyCalls,
                &$normalPublicationCalls,
                $scriptSha,
            ): void {
                $command = strtolower($event->command);
                $parameters = $event->parameters;
                $matchesScript = $command === 'evalsha'
                    ? strtolower((string) ($parameters[0] ?? '')) === $scriptSha
                    : ($command === 'eval' && ($parameters[0] ?? null) === RedisScripts::get('publish_versioned_entries'));

                if (!$matchesScript) {
                    return;
                }

                $keyCount = (int) ($parameters[1] ?? 0);
                if ($keyCount === 2) {
                    $releaseOnlyCalls++;
                } elseif ((int) ($parameters[2 + $keyCount + 5] ?? 0) > 0) {
                    $normalPublicationCalls++;
                }
            });
        }

        DB::listen(function (QueryExecuted $event) use (
            &$selectCount,
            &$buildKey,
            &$wakeKey,
            &$oldEntryKey,
            $name,
            $table,
            $keys,
        ): void {
            $sql = strtolower(ltrim($event->sql));
            if (
                !str_starts_with($sql, 'select')
                || !str_contains($sql, 'authors')
                || !str_contains($sql, 'limit 1')
                || !in_array($name, $event->bindings, true)
            ) {
                return;
            }

            $selectCount++;
            if ($selectCount !== 1) {
                return;
            }

            $buildKeys = $this->cacheKeysMatching($keys->tablePrefix($table) . ':build:q:');
            $this->assertCount(1, $buildKeys);
            $buildKey = $buildKeys[0];
            $this->assertSame(1, preg_match('/\\:build:q:v([^:]+):([^:]+):([a-f0-9]{32})$/', $buildKey, $match));
            $token = $this->cacheStore()->getRaw($buildKey);
            $this->assertIsString($token);
            $oldEntryKey = $keys->queryEntry($table, $match[2], $match[3]);
            $wakeKey = $keys->wake($table, 'q', $match[3], $token);
            $this->cacheStore()->increment($keys->version($table));
        });

        try {
            $rows = Author::query()->where('name', $name)->limit(1)->get();
        } finally {
            $redisConnection->unsetEventDispatcher();
        }

        $this->assertSame(1, $selectCount);
        $this->assertSame([$name], $rows->pluck('name')->all());
        $this->assertNotNull($buildKey);
        $this->assertNotNull($wakeKey);
        $this->assertNotNull($oldEntryKey);
        $this->assertNull($this->cacheStore()->readHashField($oldEntryKey, 'm'));
        $this->assertNull($this->cacheStore()->readHashField($oldEntryKey, 'r'));
        $this->assertNull($this->cacheStore()->getRaw($buildKey));
        $this->assertSame(
            0,
            $redisConnection->llen($wakeKey),
        );

        if (!$isPhpRedis) {
            $this->assertSame(0, $releaseOnlyCalls);
            $this->assertSame(1, $normalPublicationCalls);
        }
    }
}
