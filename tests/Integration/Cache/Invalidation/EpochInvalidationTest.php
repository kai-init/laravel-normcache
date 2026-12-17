<?php

namespace NormCache\Tests\Integration\Cache\Invalidation;

use Illuminate\Database\Events\MigrationsEnded;
use Illuminate\Support\Facades\DB;
use NormCache\Cache\CacheRuntime;
use NormCache\CacheManager;
use NormCache\Facades\NormCache;
use NormCache\Invalidator;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\FailureReporter;
use NormCache\Support\QueryIdentity;
use NormCache\Support\RedisStore;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Values\CacheConfig;

final class EpochInvalidationTest extends TestCase
{
    public function test_flush_all_evicts_a_primary_key_read(): void
    {
        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1, 'title' => 'Before', 'views' => 0, 'published' => true,
            'author_id' => 1, 'created_at' => now(), 'updated_at' => now(),
        ]);

        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;
        $this->assertSame('Before', $read());

        DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");

        $this->assertTrue(NormCache::flushAll());
        $this->app->forgetScopedInstances();

        $this->assertSame('Changed', $read());
    }

    public function test_epoch_advance_during_a_cold_fill_never_serves_the_old_result(): void
    {
        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1, 'title' => 'Before', 'views' => 0, 'published' => true,
            'author_id' => 1, 'created_at' => now(), 'updated_at' => now(),
        ]);

        $query = fn() => RawPost::query()->toBase()->orderBy('id')->get();
        $changed = false;
        DB::listen(function ($event) use (&$changed): void {
            if (!$changed && str_contains($event->sql, 'from ' . DB::connection()->getQueryGrammar()->wrapTable('posts'))) {
                $changed = true;
                DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");
                $this->cacheStore()->increment($this->cacheKeys()->epoch());
            }
        });

        $this->assertSame('Changed', $query()->first()->title);
        $this->assertTrue($changed);
        $this->assertSame([], $this->cacheQueryKeysWithField('m'));

        $this->app->forgetScopedInstances();
        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Changed', $query()->first()->title);
        DB::disableQueryLog();

        $this->assertCount(2, DB::getQueryLog());
    }

    public function test_a_flush_all_from_another_process_reaches_a_live_worker(): void
    {
        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1, 'title' => 'Before', 'views' => 0, 'published' => true,
            'author_id' => 1, 'created_at' => now(), 'updated_at' => now(),
        ]);

        $original = $this->app->make(CacheConfig::class);
        $this->app->instance(CacheConfig::class, CacheConfig::fromArray(
            [...(array) config('normcache'), 'epoch_refresh_seconds' => 1],
        ));
        $this->app->forgetScopedInstances();

        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;
        $this->assertSame('Before', $read());

        DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");
        $this->assertTrue($this->foreignCacheManager()->flushAll());

        usleep(1_050_000);

        try {
            $this->assertSame(
                'Changed',
                $read(),
                'a global flush must reach a live worker once the refresh interval lapses',
            );
        } finally {
            $this->app->instance(CacheConfig::class, $original);
            $this->app->forgetScopedInstances();
        }
    }

    private function foreignCacheManager(): CacheManager
    {
        $config = $this->app->make(CacheConfig::class);
        $store = $this->app->make(RedisStore::class);
        $keys = $this->app->make(CacheKeyBuilder::class);

        return new CacheManager(
            $config,
            new CacheRuntime($config, $store, $keys, $this->app->make(FailureReporter::class)),
            $store,
            $keys,
            $this->app->make(Invalidator::class),
            $this->app->make(TableIdentityResolver::class),
            $this->app->make(QueryIdentity::class),
        );
    }

    public function test_an_epoch_advanced_by_another_process_is_observed_next_scope(): void
    {
        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1, 'title' => 'Before', 'views' => 0, 'published' => true,
            'author_id' => 1, 'created_at' => now(), 'updated_at' => now(),
        ]);

        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;
        $this->assertSame('Before', $read());
        $this->assertSame('Before', $read());

        DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");
        $this->cacheStore()->increment($this->cacheKeys()->epoch());

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read());
        DB::disableQueryLog();

        $this->assertSame([], DB::getQueryLog());

        $this->app->forgetScopedInstances();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Changed', $read());
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_completed_migrations_advance_the_epoch_while_cache_is_disabled_by_configuration(): void
    {
        $epochKey = $this->cacheKeys()->epoch();
        $before = (int) ($this->cacheStore()->getRaw($epochKey) ?? '0');
        $original = $this->app->make(CacheConfig::class);
        $config = (array) config('normcache');
        $config['enabled'] = false;

        $this->app->instance(CacheConfig::class, CacheConfig::fromArray($config));
        $this->app->forgetScopedInstances();

        try {
            $this->app['events']->dispatch(new MigrationsEnded('up'));
        } finally {
            $this->app->instance(CacheConfig::class, $original);
            $this->app->forgetScopedInstances();
        }

        $this->assertSame(
            $before + 1,
            (int) $this->cacheStore()->getRaw($epochKey),
        );
    }

    public function test_only_real_migrations_advance_the_epoch_and_evict_warm_rows(): void
    {
        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1, 'title' => 'Before', 'views' => 0, 'published' => true,
            'author_id' => 1, 'created_at' => now(), 'updated_at' => now(),
        ]);

        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;
        $this->assertSame('Before', $read());
        $this->assertWarmCacheHit($read);
        $key = $this->cacheKeys()->epoch();
        $before = $this->cacheStore()->getRaw($key);

        DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");
        event(new MigrationsEnded('up', ['pretend' => true]));
        event(new MigrationsEnded('down', ['pretend' => true]));
        $this->assertSame($before, $this->cacheStore()->getRaw($key));
        $this->assertSame('Before', $read());

        event(new MigrationsEnded('up'));
        $this->assertSame((string) ((int) $before + 1), $this->cacheStore()->getRaw($key));
        $this->app->forgetScopedInstances();

        $this->assertSame('Changed', $read());
    }

    public function test_stale_epoch_worker_adopts_newer_epoch_payloads_instead_of_clobbering_them(): void
    {
        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1, 'title' => 'Before', 'views' => 1, 'published' => true,
            'author_id' => 1, 'created_at' => now(), 'updated_at' => now(),
        ]);

        // Memoize epoch 0 in the current worker scope.
        $this->assertSame('Before', RawPost::query()->toBase()->where('id', 1)->first()?->title);
        $this->assertSame('Before', RawPost::query()->toBase()->where('published', true)->limit(1)->get()->first()?->title);
        $this->assertSame(1, RawPost::query()->toBase()->where('published', true)->count());

        // Another worker flushes the epoch and writes fresh epoch-1 data.
        DB::connection()->getPdo()->exec("update posts set title = 'After', views = 2 where id = 1");
        $this->assertTrue($this->foreignCacheManager()->flushAll());
        $this->app->forgetScopedInstances();

        $this->assertSame('After', RawPost::query()->toBase()->where('id', 1)->first()?->title);
        $this->assertSame('After', RawPost::query()->toBase()->where('published', true)->limit(1)->get()->first()?->title);
        $this->assertSame(1, RawPost::query()->toBase()->where('published', true)->count());

        // Each stale-epoch worker (direct-pk, limit(1) canonical, scalar) catches up to epoch 1 instead of clobbering.
        $checks = [
            fn() => $this->assertSame('After', RawPost::query()->toBase()->where('id', 1)->first()?->title),
            fn() => $this->assertSame('After', RawPost::query()->toBase()->where('published', true)->limit(1)->get()->first()?->title),
            fn() => $this->assertSame(1, RawPost::query()->toBase()->where('published', true)->count()),
        ];

        foreach ($checks as $check) {
            $staleRuntime = new CacheRuntime(
                $this->app->make(CacheConfig::class),
                $this->app->make(RedisStore::class),
                $this->app->make(CacheKeyBuilder::class),
                $this->app->make(FailureReporter::class),
            );
            $staleRuntime->rememberState('0', false);
            $this->app->forgetScopedInstances();
            $this->app->instance(CacheRuntime::class, $staleRuntime);

            DB::flushQueryLog();
            DB::enableQueryLog();
            try {
                $check();
                $this->assertSame([], DB::getQueryLog());
            } finally {
                DB::disableQueryLog();
            }
            $this->assertSame('1', $staleRuntime->epoch());
        }

        // An up-to-date worker still hits the epoch-1 entries with zero SQL.
        $this->app->forgetScopedInstances();
        $this->assertWarmCacheHit(fn() => RawPost::query()->toBase()->where('id', 1)->first());
        $this->assertWarmCacheHit(fn() => RawPost::query()->toBase()->where('published', true)->limit(1)->get());
        $this->assertWarmCacheHit(fn() => RawPost::query()->toBase()->where('published', true)->count());
    }

    public function test_direct_pk_cold_fill_racing_an_epoch_advance_does_not_publish_stale_row(): void
    {
        if (!$this->cacheStore()->supportsAtomicMget()) {
            $this->markTestSkipped('Atomic cross-slot epoch validation runs on standalone Redis.');
        }

        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1, 'title' => 'Before', 'views' => 0, 'published' => true,
            'author_id' => 1, 'created_at' => now(), 'updated_at' => now(),
        ]);

        $changed = false;
        DB::listen(function ($event) use (&$changed): void {
            if (!$changed && str_contains($event->sql, 'from ' . DB::connection()->getQueryGrammar()->wrapTable('posts'))) {
                $changed = true;
                DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");
                $this->cacheStore()->increment($this->cacheKeys()->epoch());
            }
        });

        RawPost::query()->toBase()->where('id', 1)->first();
        $this->assertTrue($changed);
        $this->assertSame([], $this->cacheKeysMatching(':r:g'));

        $this->app->forgetScopedInstances();
        $this->assertSame('Changed', RawPost::query()->toBase()->where('id', 1)->first()?->title);
    }
}
