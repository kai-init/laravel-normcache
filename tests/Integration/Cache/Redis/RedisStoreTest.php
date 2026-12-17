<?php

namespace NormCache\Tests\Integration\Cache\Redis;

use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\Connections\PredisClusterConnection;
use Illuminate\Redis\RedisManager;
use Illuminate\Support\Facades\Redis;
use NormCache\Payload\MembershipCodec;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\RedisProtocol;
use NormCache\Support\RedisStore;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\TestCase;
use NormCache\Values\CacheConfig;
use Predis\Client;
use ReflectionProperty;

final class RecordingPredisClusterConnection extends PredisClusterConnection
{
    public int $pipelineCalls = 0;

    public int $directMgetCalls = 0;

    public int $evalShaCalls = 0;

    public function command($method, array $parameters = [])
    {
        if (strtolower((string) $method) === 'mget') {
            $this->directMgetCalls++;

            $keys = $parameters[0] ?? [];

            if (!is_array($keys)) {
                $keys = $parameters;
            }

            return array_map(
                static fn(string $key): string => "value:{$key}",
                $keys,
            );
        }

        if (strtolower((string) $method) === 'evalsha') {
            $this->evalShaCalls++;
        }

        return null;
    }

    public function pipeline(...$arguments)
    {
        $this->pipelineCalls++;

        return [];
    }
}

final class RedisStoreTest extends TestCase
{
    public function test_predis_cluster_cross_slot_reads_use_one_pipeline(): void
    {
        $connection = new RecordingPredisClusterConnection(new Client);
        $store = new RedisStore(app(CacheConfig::class));
        $property = new ReflectionProperty($store, 'connection');
        $property->setValue($store, $connection);

        $store->mget([
            '{slot-a}:version',
            '{slot-b}:version',
        ]);

        $this->assertSame([
            'pipeline_calls' => 1,
            'direct_mget_calls' => 0,
        ], [
            'pipeline_calls' => $connection->pipelineCalls,
            'direct_mget_calls' => $connection->directMgetCalls,
        ]);
    }

    public function test_predis_cluster_same_slot_reads_use_direct_mget(): void
    {
        $connection = new RecordingPredisClusterConnection(new Client);
        $store = new RedisStore(app(CacheConfig::class));
        $property = new ReflectionProperty($store, 'connection');
        $property->setValue($store, $connection);

        $keys = ['{slot-a}:version', '{slot-a}:generation'];

        $this->assertSame([
            '{slot-a}:version' => 'value:{slot-a}:version',
            '{slot-a}:generation' => 'value:{slot-a}:generation',
        ], $store->mget($keys));
        $this->assertSame([
            'pipeline_calls' => 0,
            'direct_mget_calls' => 1,
        ], [
            'pipeline_calls' => $connection->pipelineCalls,
            'direct_mget_calls' => $connection->directMgetCalls,
        ]);
    }

    public function test_cluster_table_invalidations_remain_separate_scripts(): void
    {
        $connection = new RecordingPredisClusterConnection(new Client);
        $store = new RedisStore(app(CacheConfig::class));
        $property = new ReflectionProperty($store, 'connection');
        $property->setValue($store, $connection);

        $store->invalidateTableStates([
            [
                'versionKey' => '{table-a}:version',
                'generationKey' => '{table-a}:generation',
                'mode' => 'generation',
                'tokens' => [],
                'rowPrefix' => '{table-a}:rows:',
            ],
            [
                'versionKey' => '{table-b}:version',
                'generationKey' => '{table-b}:generation',
                'mode' => 'generation',
                'tokens' => [],
                'rowPrefix' => '{table-b}:rows:',
            ],
        ]);

        $this->assertSame(2, $connection->evalShaCalls);
    }

    public function test_phpredis_raw_operations_preserve_the_shared_serializer(): void
    {
        $connection = Redis::connection('normcache-test');

        if (!$connection instanceof PhpRedisConnection) {
            $this->markTestSkipped('PhpRedis only.');
        }

        $client = $connection->client();
        $originalSerializer = $client->getOption(\Redis::OPT_SERIALIZER);
        $sharedKey = 'test:shared-serialized-value';
        $rawKey = 'test:raw-normcache-value';

        try {
            $client->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_PHP);
            $connection->set($sharedKey, ['value' => 123]);

            $store = app(RedisStore::class);
            $store->setRawForever($rawKey, 'raw-value');

            $this->assertSame('raw-value', $store->getRaw($rawKey));
            $this->assertSame(['value' => 123], $connection->get($sharedKey));
            $this->assertSame(
                \Redis::SERIALIZER_PHP,
                $client->getOption(\Redis::OPT_SERIALIZER),
            );
        } finally {
            $client->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_NONE);
            $connection->del($sharedKey, $rawKey);
            $client->setOption(\Redis::OPT_SERIALIZER, $originalSerializer);
        }
    }

    public function test_phpredis_lua_owner_comparison_supports_shared_serializer(): void
    {
        $connection = Redis::connection('normcache-test');

        if (!$connection instanceof PhpRedisConnection) {
            $this->markTestSkipped('PhpRedis only.');
        }

        $client = $connection->client();
        $originalSerializer = $client->getOption(\Redis::OPT_SERIALIZER);
        $buildingKey = 'test:{nc:x:serializer}:build';
        $wakeKey = 'test:{nc:x:serializer}:wake';
        $token = str_repeat('a', 32);

        try {
            $client->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_PHP);
            $store = app(RedisStore::class);

            $this->assertTrue($this->claimBuildForTest($buildingKey, $token, 60));
            $this->assertTrue($store->releaseBuilding($buildingKey, $wakeKey, $token));
            $this->assertNull($store->getRaw($buildingKey));
            $this->assertSame(
                \Redis::SERIALIZER_PHP,
                $client->getOption(\Redis::OPT_SERIALIZER),
            );
        } finally {
            $client->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_NONE);
            $connection->del($buildingKey, $wakeKey);
            $client->setOption(\Redis::OPT_SERIALIZER, $originalSerializer);
        }
    }

    public function test_phpredis_unified_query_hash_protocol_supports_shared_serializer(): void
    {
        $connection = Redis::connection('normcache-test');

        if (!$connection instanceof PhpRedisConnection) {
            $this->markTestSkipped('PhpRedis only.');
        }

        $client = $connection->client();
        $originalSerializer = $client->getOption(\Redis::OPT_SERIALIZER);
        $store = app(RedisStore::class);
        $keys = app(CacheKeyBuilder::class);
        $table = app(TableIdentityResolver::class)
            ->resolve($this->app['db']->connection(), 'posts');
        $this->assertNotNull($table);

        $versionKey = $keys->version($table);
        $generationKey = $keys->generation($table);
        $entryKey = $keys->queryEntry($table, 'u', 'serializer-query');
        $buildKey = $keys->queryBuild($table, '0', 'u', 'serializer-query');
        $token = str_repeat('a', 32);
        $wakeKey = $keys->wake($table, 'q', 'serializer-query', $token);

        try {
            $client->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_PHP);

            $this->assertTrue($this->claimBuildForTest($buildKey, $token, 30));
            $this->assertTrue($store->publishVersionedEntries(
                entryKeys: [],
                entryPayloads: [],
                ttl: 60,
                versionKeys: [$versionKey, $generationKey],
                expectedVersions: ['0', '0'],
                membershipKey: $entryKey,
                membershipPayload: 'membership-payload',
                membershipTtl: 60,
                buildingKey: $buildKey,
                wakeKey: $wakeKey,
                token: $token,
            ));

            $reply = $store->fetchTableQuery(
                $versionKey,
                $generationKey,
                $keys->tablePrefix($table),
                'u',
                'serializer-query',
            );
            $reply = array_map(static fn(mixed $value): mixed => $value ?? false, $reply);
            $this->assertSame(['membership', '0', '0', 'membership-payload', 0, false], $reply);
            $this->assertSame('membership-payload', $store->readHashField($entryKey, 'm'));
            $this->assertSame(
                \Redis::SERIALIZER_PHP,
                $client->getOption(\Redis::OPT_SERIALIZER),
            );
        } finally {
            $client->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_NONE);
            $connection->del($entryKey, $buildKey, $wakeKey);
            $client->setOption(\Redis::OPT_SERIALIZER, $originalSerializer);
        }
    }

    public function test_release_building_wakes_each_configured_waiter(): void
    {
        $connection = Redis::connection('normcache-test');
        $config = CacheConfig::fromArray([
            ...config('normcache'),
            'stampede_wake_tokens' => 3,
            'building_lock_ttl' => 19,
            'stampede_wait_ms' => 1200,
        ]);
        $store = new RedisStore($config);
        $buildingKey = 'test:{nc:x:wake-count}:build';
        $wakeKey = 'test:{nc:x:wake-count}:wake';
        $token = str_repeat('a', 32);

        try {
            $this->assertTrue($this->claimBuildForTest($buildingKey, $token, 60));
            $this->assertTrue($store->releaseBuilding($buildingKey, $wakeKey, $token));
            $this->assertSame(0, $connection->llen($wakeKey));
            $store->claimBuild($buildingKey, $token, 60);
            $store->claimBuild($buildingKey, 'waiter', 60);
            $this->assertTrue($store->releaseBuilding($buildingKey, $wakeKey, $token));
            $this->assertSame(3, $connection->llen($wakeKey));
            $this->assertEqualsWithDelta($config->wakeTtl(), $connection->ttl($wakeKey), 1);
        } finally {
            $connection->del($buildingKey, $wakeKey);
        }
    }

    public function test_phpredis_raw_mode_is_applied_to_a_replacement_client(): void
    {
        $connection = Redis::connection('normcache-test');

        if (
            !$connection instanceof PhpRedisConnection
            || !$connection->client() instanceof \Redis
        ) {
            $this->markTestSkipped('Standalone PhpRedis only.');
        }

        $store = app(RedisStore::class);
        $store->getRaw('test:warm-store-connection');

        $property = new ReflectionProperty($connection, 'client');
        $originalClient = $connection->client();
        $replacement = new \Redis;
        $replacement->connect(
            (string) env('REDIS_HOST', '127.0.0.1'),
            (int) env('REDIS_PORT', 6379),
        );
        $replacement->select(15);
        $replacement->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_PHP);
        $key = 'test:replacement-client-value';

        try {
            $property->setValue($connection, $replacement);

            $store->setRawForever($key, 'replacement-raw-value');

            $this->assertSame('replacement-raw-value', $store->getRaw($key));
            $this->assertSame(
                \Redis::SERIALIZER_PHP,
                $replacement->getOption(\Redis::OPT_SERIALIZER),
            );
        } finally {
            $replacement->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_NONE);
            $replacement->del($key);
            $property->setValue($connection, $originalClient);
            $replacement->close();
        }
    }

    public function test_inline_membership_limit_switches_to_the_overlay_only_above_the_boundary(): void
    {
        $store = app(RedisStore::class);
        $keys = app(CacheKeyBuilder::class);
        $table = app(TableIdentityResolver::class)->resolve($this->app['db']->connection(), 'posts');
        $entry = $keys->queryEntry($table, 'u', 'boundary');
        $this->writeCacheField($entry, 'v', '0');
        $this->writeCacheField($entry, 'r', 'overlay-payload');
        $store->setRaw($keys->row($table, '0', 'i:1'), 'row-payload', 60);

        $membership = app(MembershipCodec::class)->encode('0', '0', ['i:1']);
        $read = fn() => $store->fetchTableQuery(
            $keys->version($table),
            $keys->generation($table),
            $keys->tablePrefix($table),
            'u',
            'boundary',
            includeRows: true,
        );

        $atLimit = str_pad($membership, RedisProtocol::INLINE_MEMBERSHIP_BYTES);
        $this->writeCacheField($entry, 'm', $atLimit);
        $this->assertSame(['row-payload'], $read()[6]);

        $this->writeCacheField($entry, 'm', $atLimit . ' ');
        $this->assertSame(['overlay-payload'], $read()[6]);
    }

    public function test_canonical_fast_path_publishes_rows_and_membership_together(): void
    {
        $store = app(RedisStore::class);
        $keys = app(CacheKeyBuilder::class);
        $table = app(TableIdentityResolver::class)
            ->resolve($this->app['db']->connection(), 'posts');
        $versionKey = $keys->version($table);
        $generationKey = $keys->generation($table);
        $membershipKey = $keys->queryEntry($table, 'u', 'query');
        $buildKey = $keys->queryBuild($table, '0', 'u', 'query');
        $token = str_repeat('a', 32);
        $wakeKey = $keys->wake($table, 'q', 'query', $token);
        $rowKey = $keys->row($table, '0', 'i:1');
        $membership = app(MembershipCodec::class)->encode('0', '0', ['i:1']);

        $this->assertTrue($this->claimBuildForTest($buildKey, $token, 5));
        $this->assertTrue($store->publishVersionedEntries(
            entryKeys: [$rowKey],
            entryPayloads: ['row-payload'],
            ttl: 3600,
            versionKeys: [$versionKey, $generationKey],
            expectedVersions: ['0', '0'],
            membershipKey: $membershipKey,
            membershipPayload: $membership,
            membershipTtl: 60,
            buildingKey: $buildKey,
            wakeKey: $wakeKey,
            token: $token,
        ));

        $result = $store->fetchTableQuery(
            versionKey: $versionKey,
            generationKey: $generationKey,
            tablePrefix: $keys->tablePrefix($table),
            namespace: 'u',
            queryHash: 'query',
        );

        $result = array_map(static fn(mixed $value): mixed => $value ?? false, $result);
        $this->assertSame(['membership', '0', '0', $membership, 0, false], $result);
        $this->assertSame('row-payload', $store->getRaw($rowKey));

        $store->increment($versionKey);
        $this->assertSame('miss', $store->fetchTableQuery(
            $versionKey,
            $generationKey,
            $keys->tablePrefix($table),
            'u',
            'query',
        )[0]);
    }

    public function test_canonical_publication_rejects_membership_after_state_changes(): void
    {
        $store = app(RedisStore::class);
        $keys = app(CacheKeyBuilder::class);
        $table = app(TableIdentityResolver::class)
            ->resolve($this->app['db']->connection(), 'posts');
        $versionKey = $keys->version($table);
        $generationKey = $keys->generation($table);
        $membershipKey = $keys->queryEntry($table, 'u', 'changed');
        $buildKey = $keys->queryBuild($table, '0', 'u', 'changed');
        $token = str_repeat('d', 32);
        $wakeKey = $keys->wake($table, 'q', 'changed', $token);
        $rowKey = $keys->row($table, '0', 'i:1');

        $this->assertTrue($this->claimBuildForTest($buildKey, $token, 5));
        $store->increment($versionKey);
        $newBuild = $keys->queryBuild($table, '1', 'u', 'changed');
        $newToken = str_repeat('e', 32);
        $this->assertTrue($this->claimBuildForTest($newBuild, $newToken, 5));
        $this->assertTrue($store->publishVersionedEntries(
            entryKeys: [],
            entryPayloads: [],
            ttl: 3600,
            versionKeys: [$versionKey, $generationKey],
            expectedVersions: ['1', '0'],
            buildingKey: $newBuild,
            wakeKey: $keys->wake($table, 'q', 'changed', $newToken),
            token: $newToken,
            membershipKey: $membershipKey,
            membershipPayload: 'new membership',
            membershipTtl: 60,
            overlay: 'new overlay',
        ));

        $this->assertFalse($store->publishVersionedEntries(
            entryKeys: [$rowKey],
            entryPayloads: ['row-payload'],
            ttl: 3600,
            versionKeys: [$versionKey, $generationKey],
            expectedVersions: ['0', '0'],
            buildingKey: $buildKey,
            wakeKey: $wakeKey,
            token: $token,
            membershipKey: $membershipKey,
            membershipPayload: app(MembershipCodec::class)->encode('0', '0', ['i:1']),
            membershipTtl: 60,
        ));
        $this->assertSame('1', $store->readHashField($membershipKey, 'v'));
        $this->assertSame('new membership', $store->readHashField($membershipKey, 'm'));
        $this->assertSame('new overlay', $store->readHashField($membershipKey, 'r'));
        $this->assertNull($store->getRaw($rowKey));
    }

    public function test_membership_fetch_claims_after_version_changes(): void
    {
        $store = app(RedisStore::class);
        $keys = app(CacheKeyBuilder::class);
        $table = app(TableIdentityResolver::class)
            ->resolve($this->app['db']->connection(), 'posts');
        $versionKey = $keys->version($table);
        $generationKey = $keys->generation($table);
        $prefix = $keys->tablePrefix($table);
        $membershipKey = $keys->queryEntry($table, 'u', 'query');
        $membership = app(MembershipCodec::class)->encode('0', '0', ['i:1']);
        $this->writeCacheField($membershipKey, 'v', '0');
        $this->writeCacheField($membershipKey, 'm', $membership);

        $canonical = $store->fetchTableQuery(
            $versionKey,
            $generationKey,
            $prefix,
            'u',
            'query',
        );

        $canonical = array_map(static fn(mixed $value): mixed => $value ?? false, $canonical);
        $this->assertSame(['membership', '0', '0', $membership, 0, false], $canonical);

        $store->increment($versionKey);
        $token = str_repeat('b', 32);
        $miss = $store->fetchTableQuery(
            $versionKey,
            $generationKey,
            $prefix,
            'u',
            'query',
            $token,
            30,
        );
        $miss = array_map(static fn(mixed $value): mixed => $value ?? false, $miss);
        $this->assertSame(['miss', '1', '0', false, 1, $token], $miss);
    }

    public function test_multiple_table_states_are_invalidated_together(): void
    {
        $store = app(RedisStore::class);
        $keys = app(CacheKeyBuilder::class);
        $tables = app(TableIdentityResolver::class);
        $connection = $this->app['db']->connection();
        $posts = $tables->resolve($connection, 'posts');
        $authors = $tables->resolve($connection, 'authors');
        $authorRow = $keys->row($authors, '0', 'i:123');

        $store->setRawForever($authorRow, 'cached-row');
        $store->invalidateTableStates([
            [
                'versionKey' => $keys->version($posts),
                'generationKey' => $keys->generation($posts),
                'mode' => 'generation',
                'tokens' => ['i:123'],
                'rowPrefix' => $keys->tablePrefix($posts) . ':r:g',
            ],
            [
                'versionKey' => $keys->version($authors),
                'generationKey' => $keys->generation($authors),
                'mode' => 'precise',
                'tokens' => ['i:123'],
                'rowPrefix' => $keys->tablePrefix($authors) . ':r:g',
            ],
        ]);

        $this->assertSame('1', $store->getRaw($keys->version($posts)));
        $this->assertSame('1', $store->getRaw($keys->generation($posts)));
        $this->assertSame('1', $store->getRaw($keys->version($authors)));
        $this->assertNull($store->getRaw($authorRow));
    }

    public function test_expired_owner_cannot_publish_or_release_a_replacement_lease(): void
    {
        $store = app(RedisStore::class);
        $key = 'test:{nc:x:lease}:result:u';
        $build = 'test:{nc:x:lease}:build';
        $wake = 'test:{nc:x:lease}:wake:' . str_repeat('a', 32);

        $store->setRawForever($build, str_repeat('b', 32));

        $this->assertFalse($store->publishVersionedEntries(
            entryKeys: [$key],
            entryPayloads: ['stale'],
            ttl: 60,
            versionKeys: [],
            expectedVersions: [],
            buildingKey: $build,
            wakeKey: $wake,
            token: str_repeat('a', 32),
        ));
        $this->assertNull($store->getRaw($key));
        $this->assertSame(str_repeat('b', 32), $store->getRaw($build));
    }

    public function test_repair_publication_is_version_protected(): void
    {
        $store = app(RedisStore::class);
        $keys = app(CacheKeyBuilder::class);
        $table = app(TableIdentityResolver::class)
            ->resolve($this->app['db']->connection(), 'posts');
        $row = $keys->row($table, '0', 'i:1');
        $build = $keys->rowBuild($table, '0', 'i:1');
        $token = str_repeat('a', 32);
        $wake = $keys->wake($table, 'r', 'i:1', $token);
        $this->assertTrue($this->claimBuildForTest($build, $token, 5));

        $this->assertTrue($store->publishVersionedEntries(
            entryKeys: [$row],
            entryPayloads: ['repaired'],
            ttl: 3600,
            versionKeys: [$keys->version($table), $keys->generation($table)],
            expectedVersions: ['0', '0'],
            buildingKey: $build,
            wakeKey: $wake,
            token: $token,
        ));
        $this->assertSame('repaired', $store->getRaw($row));

        $mismatchRow = $keys->row($table, '0', 'i:2');
        $store->increment($keys->version($table));
        $this->assertTrue($this->claimBuildForTest($build, $token, 5));

        $this->assertFalse($store->publishVersionedEntries(
            entryKeys: [$mismatchRow],
            entryPayloads: ['stale'],
            ttl: 3600,
            versionKeys: [$keys->version($table), $keys->generation($table)],
            expectedVersions: ['0', '0'],
            buildingKey: $build,
            wakeKey: $wake,
            token: $token,
        ));
        $this->assertNull($store->getRaw($mismatchRow));
    }

    public function test_non_empty_redis_connection_prefix_supports_full_read_write_and_control_cycle(): void
    {
        $originalManager = Redis::getFacadeRoot();
        $unprefixed = $originalManager->connection('normcache-test');
        $prefix = 'laravel_database_';
        $redisConfig = config('database.redis');
        $redisConfig['options']['prefix'] = $prefix;

        Redis::swap(new RedisManager($this->app, $redisConfig['client'], $redisConfig));
        $this->app->forgetInstance(RedisStore::class);
        $this->app->forgetScopedInstances();

        try {
            $author = Author::query()->create(['name' => 'Prefixed']);
            $readOne = static fn(): ?string => Author::query()->find($author->getKey())?->name;
            $readAll = static fn(): array => Author::query()->orderBy('id')->get()->pluck('name')->all();

            $this->assertSame('Prefixed', $readOne());
            $this->assertSame(['Prefixed'], $readAll());
            $this->assertWarmCacheHit($readOne);
            $this->assertWarmCacheHit($readAll);

            Author::query()->whereKey($author->getKey())->update(['name' => 'Updated']);
            $this->assertSame('Updated', $readOne());
            $this->assertSame(['Updated'], $readAll());
            $this->assertWarmCacheHit($readOne);

            $cache = $this->cacheManager();
            $this->assertTrue($cache->disableCache());
            $this->assertTrue($cache->cacheDisabled());
            $this->assertSame('1', $unprefixed->get($prefix . $this->cacheKeys()->disabled()));
            $this->assertNotNull($cache->enableCache());
            $this->assertFalse($cache->cacheDisabled());
            $this->assertTrue($cache->flushAll());
            $this->assertSame('Updated', $readOne());
        } finally {
            Redis::swap($originalManager);
            $this->app->forgetInstance(RedisStore::class);
            $this->app->forgetScopedInstances();
        }
    }
}
