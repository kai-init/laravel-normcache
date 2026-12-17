<?php

namespace NormCache\Tests\Unit;

use NormCache\Tests\UnitTestCase;
use NormCache\Values\CacheConfig;
use PHPUnit\Framework\Attributes\DataProvider;

final class CacheConfigTest extends UnitTestCase
{
    public function test_laravel_merges_package_defaults_and_application_overrides(): void
    {
        $config = app(CacheConfig::class);

        $this->assertSame('normcache-test', $config->connection);
        $this->assertSame('test:', $config->keyPrefix);
        $this->assertSame('auto', $config->serializer);
        $this->assertSame(3600, $config->rowTtl);
        $this->assertSame(60, $config->queryTtl);
        $this->assertSame(1000, $config->maxPreciseInvalidationKeys);
        $this->assertSame(5, $config->buildingLockTtl);
        $this->assertSame(200, $config->stampedeWaitMs);
        $this->assertSame(64, $config->stampedeWakeTokens);
        $this->assertTrue($config->enabled);
        $this->assertTrue($config->dispatchEvents);
        $this->assertFalse($config->debugbar);
    }

    public function test_rejects_invalid_serializer(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('serializer');

        CacheConfig::fromArray([...config('normcache'), 'serializer' => 'json']);
    }

    public function test_rejects_hash_tag_characters_in_key_prefix(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('key_prefix');

        CacheConfig::fromArray([...config('normcache'), 'key_prefix' => 'tenant:{unsafe}:']);
    }

    #[DataProvider('invalidSafetyValues')]
    public function test_rejects_invalid_safety_values(string $key, int $value): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage($key);

        CacheConfig::fromArray([...config('normcache'), $key => $value]);
    }

    public static function invalidSafetyValues(): array
    {
        return [
            ['max_precise_invalidation_keys', 1001],
            ['building_lock_ttl', 0],
            ['row_ttl', 0],
            ['query_ttl', 0],
            ['stampede_wake_tokens', 0],
            ['stampede_wake_tokens', -1],
            ['stampede_wake_tokens', 1001],
        ];
    }

    public function test_accepts_the_maximum_stampede_wake_token_count(): void
    {
        $config = CacheConfig::fromArray([...config('normcache'), 'stampede_wake_tokens' => 1000]);

        $this->assertSame(1000, $config->stampedeWakeTokens);
    }
}
