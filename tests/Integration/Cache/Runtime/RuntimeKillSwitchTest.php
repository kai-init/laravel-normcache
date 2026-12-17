<?php

namespace NormCache\Tests\Integration\Cache\Runtime;

use Illuminate\Support\Facades\DB;
use NormCache\Cache\CacheRuntime;
use NormCache\Facades\NormCache;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class RuntimeKillSwitchTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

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
    }

    #[DataProvider('readShapes')]
    public function test_disabled_reads_bypass_to_the_database(bool $direct): void
    {
        $read = $direct
            ? fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title
            : fn() => RawPost::query()->toBase()->orderBy('id')->get()->first()?->title;

        $this->assertSame('Before', $read());
        $this->assertSame('Before', $read());

        $this->assertTrue(NormCache::disableCache());
        $this->newScope();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read());
        $this->assertSame('Before', $read());
        DB::disableQueryLog();

        $this->assertCount(2, DB::getQueryLog());
        $this->assertSame([], $this->cacheKeysMatching(':build:'));
    }

    public static function readShapes(): array
    {
        return ['direct' => [true], 'small list' => [false]];
    }

    public function test_disabled_writes_do_not_invalidate(): void
    {
        RawPost::query()->toBase()->where('id', 1)->first();
        $versionKey = $this->cacheKeys()->version($this->postsTable());
        $before = $this->cacheStore()->getRaw($versionKey) ?? '0';

        $this->assertTrue(NormCache::disableCache());
        $this->newScope();

        RawPost::query()->toBase()->where('id', 1)->update(['title' => 'After']);

        $this->assertSame($before, $this->cacheStore()->getRaw($versionKey) ?? '0');
    }

    public function test_enable_advances_the_epoch_and_clears_the_flag(): void
    {
        $epochKey = $this->cacheKeys()->epoch();
        RawPost::query()->toBase()->where('id', 1)->first();
        $before = (int) ($this->cacheStore()->getRaw($epochKey) ?? '0');

        $this->assertTrue(NormCache::disableCache());
        $this->newScope();
        $this->assertTrue(NormCache::cacheDisabled());

        $epoch = NormCache::enableCache();

        $this->assertSame($before + 1, $epoch);
        $this->assertSame((string) ($before + 1), $this->cacheStore()->getRaw($epochKey));
        $this->assertFalse(NormCache::cacheDisabled());
    }

    public function test_store_enable_returns_the_advanced_epoch_and_clears_the_flag(): void
    {
        $epochKey = $this->cacheKeys()->epoch();
        $disabledKey = $this->cacheKeys()->disabled();
        $this->assertTrue(NormCache::disableCache());
        $before = (int) ($this->cacheStore()->getRaw($epochKey) ?? '0');
        $this->assertNotNull($this->cacheStore()->getRaw($disabledKey));

        $epoch = $this->cacheStore()->enableCache($epochKey, $disabledKey);

        $this->assertSame($before + 1, $epoch);
        $this->assertSame((string) ($before + 1), $this->cacheStore()->getRaw($epochKey));
        $this->assertNull($this->cacheStore()->getRaw($disabledKey));
    }

    public function test_payloads_cached_before_a_disable_are_not_served_after_enable(): void
    {
        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;
        $this->assertSame('Before', $read());

        $this->assertTrue(NormCache::disableCache());
        $this->newScope();

        RawPost::query()->toBase()->where('id', 1)->update(['title' => 'Written while off']);

        $this->assertNotNull(NormCache::enableCache());
        $this->newScope();

        $this->assertSame('Written while off', $read());
    }

    public function test_reads_resume_from_cache_after_enable(): void
    {
        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;

        $this->assertTrue(NormCache::disableCache());
        $this->newScope();
        $this->assertNotNull(NormCache::enableCache());
        $this->newScope();

        $this->assertSame('Before', $read());

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read());
        DB::disableQueryLog();

        $this->assertSame([], DB::getQueryLog());
    }

    public function test_direct_reads_bypass_while_disabled_and_resume_after_enable_in_same_scope(): void
    {
        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first();
        $this->assertSame('Before', $read()->title);

        $this->assertTrue(NormCache::disableCache());
        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read()->title);
        DB::disableQueryLog();
        $this->assertCount(1, DB::getQueryLog());

        $this->assertNotNull(NormCache::enableCache());
        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read()->title);
        DB::disableQueryLog();
        $this->assertCount(1, DB::getQueryLog());

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read()->title);
        DB::disableQueryLog();
        $this->assertSame([], DB::getQueryLog());
    }

    public function test_disabled_direct_read_propagates_database_failure_without_retrying(): void
    {
        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first();
        $this->assertSame('Before', $read()->title);
        $this->assertTrue(NormCache::disableCache());

        $failure = new \RuntimeException('The primary SELECT failed.');
        $attempts = 0;
        $active = true;
        DB::connection()->beforeExecuting(static function (string $sql) use ($failure, &$attempts, &$active): void {
            $sql = strtolower(ltrim($sql));

            if ($active && str_starts_with($sql, 'select') && str_contains($sql, 'posts')) {
                $attempts++;

                throw $failure;
            }
        });

        try {
            $read();
            $this->fail('Expected the database failure to propagate.');
        } catch (\RuntimeException $exception) {
            $this->assertSame($failure, $exception);
        } finally {
            $active = false;
        }

        $this->assertSame(1, $attempts);
        $this->assertTrue($this->app->make(CacheRuntime::class)->available());
    }

    public function test_a_flag_set_by_another_process_is_observed_next_scope(): void
    {
        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;
        $this->assertSame('Before', $read());

        // Simulates another node's normcache:disable, bypassing this scope's memo.
        $this->cacheStore()->setRawForever($this->cacheKeys()->disabled(), '1');

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read());
        DB::disableQueryLog();

        $this->assertSame([], DB::getQueryLog());

        $this->newScope();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read());
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    private function postsTable()
    {
        $table = $this->app->make(TableIdentityResolver::class)
            ->resolve(DB::connection(), 'posts');
        $this->assertNotNull($table);

        return $table;
    }

    private function newScope(): void
    {
        $this->app->forgetScopedInstances();
    }
}
