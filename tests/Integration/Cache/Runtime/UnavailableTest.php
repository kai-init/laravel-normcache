<?php

namespace NormCache\Tests\Integration\Cache\Runtime;

use Illuminate\Database\Events\MigrationsEnded;
use Illuminate\Support\Facades\DB;
use NormCache\Cache\CacheRuntime;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\RedisStore;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Values\CacheConfig;
use Psr\Log\LoggerInterface;
use Psr\Log\LogLevel;

final class UnavailableTest extends TestCase
{
    public function test_first_read_fails_open_when_redis_is_not_configured(): void
    {
        DB::connection()->getPdo()->exec(
            "insert into authors (id, name) values (1, 'Author')"
        );
        DB::connection()->getPdo()->exec(
            "insert into posts
                (id, title, views, published, author_id, created_at, updated_at)
             values
                (1, 'Live database', 0, true, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        );
        $this->useMissingRedisConnection();

        $first = RawPost::query()->toBase()->orderBy('id')->get()->first();
        $second = RawPost::query()->toBase()->where('id', 1)->first();

        $this->assertSame('Live database', $first?->title);
        $this->assertSame('Live database', $second?->title);
        $this->assertFalse($this->app->make(CacheRuntime::class)->available());
    }

    public function test_cache_disabled_status_fails_open_when_redis_is_unavailable(): void
    {
        $store = $this->app->make(RedisStore::class);

        try {
            $this->app->instance(RedisStore::class, new RedisStore($this->missingConnectionConfig()));
            $this->app->forgetScopedInstances();

            $this->assertFalse($this->cacheManager()->cacheDisabled());
            $this->assertFalse($this->app->make(CacheRuntime::class)->available());
        } finally {
            $this->app->instance(RedisStore::class, $store);
            $this->app->forgetScopedInstances();
        }
    }

    public function test_reads_stop_entering_the_cache_path_after_a_failure(): void
    {
        $store = $this->app->make(RedisStore::class);

        try {
            $this->app->instance(RedisStore::class, new RedisStore($this->missingConnectionConfig()));
            $this->app->forgetScopedInstances();

            $runtime = $this->app->make(CacheRuntime::class);

            $this->assertFalse($runtime->readable());
            $this->assertFalse($this->app->make(CacheRuntime::class)->available());
            $this->assertFalse(
                $runtime->readable(),
                'a scope that has already failed must not re-enter the cache path',
            );
        } finally {
            $this->app->instance(RedisStore::class, $store);
            $this->app->forgetScopedInstances();
        }
    }

    public function test_completed_migrations_do_not_fail_when_redis_is_unavailable(): void
    {
        $store = $this->app->make(RedisStore::class);

        try {
            $this->app->instance(RedisStore::class, new RedisStore($this->missingConnectionConfig()));
            $this->app->forgetScopedInstances();

            $this->app['events']->dispatch(new MigrationsEnded('up'));

            $this->assertFalse($this->app->make(CacheRuntime::class)->available());
        } finally {
            $this->app->instance(RedisStore::class, $store);
            $this->app->forgetScopedInstances();
        }
    }

    public function test_first_write_fails_open_when_redis_is_not_configured(): void
    {
        $this->useMissingRedisConnection();

        Author::query()->toBase()->insert(['name' => 'Still written']);
        Author::query()->toBase()->where('name', 'Still written')->update([
            'name' => 'Updated',
        ]);

        $this->assertTrue(
            Author::query()->toBase()->where('name', 'Updated')->exists(),
        );
    }

    public function test_failed_update_invalidation_is_logged_as_critical(): void
    {
        $authorId = Author::query()->toBase()->insertGetId(['name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'title' => 'Before',
            'author_id' => $authorId,
        ]);

        $store = $this->app->make(RedisStore::class);
        $events = [];
        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->exactly(2))
            ->method('log')
            ->willReturnCallback(function (string $level, string $message, array $context) use (&$events): void {
                $this->assertSame(
                    LogLevel::CRITICAL,
                    $level,
                );
                $events[] = $context['event'];
            });

        try {
            $this->app->instance(LoggerInterface::class, $logger);
            $this->app->instance(RedisStore::class, new RedisStore($this->missingConnectionConfig()));
            $this->app->forgetScopedInstances();

            RawPost::query()->toBase()->where('id', 1)->update(['title' => 'After']);
            $this->assertSame([
                'invalidation_disable_failed',
                'invalidation_failed',
            ], $events);
        } finally {
            $this->app->instance(RedisStore::class, $store);
            $this->app->forgetScopedInstances();
        }
    }

    public function test_disabled_cache_reads_do_not_suppress_write_invalidation(): void
    {
        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1,
            'title' => 'Before',
            'views' => 0,
            'published' => true,
            'author_id' => 1,
            'created_at' => now(),
            'updated_at' => now(),
        ]);
        RawPost::query()->toBase()->where('id', 1)->first();

        $table = $this->app->make(TableIdentityResolver::class)
            ->resolve(DB::connection(), 'posts');
        $this->assertNotNull($table);
        $versionKey = $this->cacheKeys()->version($table);
        $before = $this->cacheStore()->getRaw($versionKey) ?? '0';

        $this->app->make(CacheRuntime::class)->disable();
        RawPost::query()->toBase()->where('id', 1)->update(['title' => 'After']);

        $this->assertSame((string) ((int) $before + 1), $this->cacheStore()->getRaw($versionKey));
        $this->app->forgetScopedInstances();
        $this->assertSame('After', RawPost::query()->toBase()->where('id', 1)->first()?->title);
    }

    private function missingConnectionConfig(): CacheConfig
    {
        return CacheConfig::fromArray([...config('normcache'), 'connection' => 'missing-normcache-connection']);
    }

    private function useMissingRedisConnection(): void
    {
        $config = $this->missingConnectionConfig();
        $this->app->instance(CacheConfig::class, $config);
        $this->app->instance(RedisStore::class, new RedisStore($config));
        $this->app->forgetScopedInstances();
    }
}
