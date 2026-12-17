<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use NormCache\Cache\BuildLeaseCoordinator;
use NormCache\Cache\RowRepairer;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class UnifiedQueryEntryTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $author = Author::query()->create(['name' => 'Author']);

        foreach (range(1, 4) as $index) {
            RawPost::query()->toBase()->insert([
                'title' => "Post {$index}",
                'views' => $index,
                'published' => true,
                'author_id' => $author->getKey(),
                'created_at' => now(),
                'updated_at' => now(),
            ]);
        }
    }

    public function test_canonical_fill_with_seeded_rows_uses_one_mget(): void
    {
        $this->skipWhenCommandStatsAreSharded();

        foreach (range(1, 4) as $id) {
            RawPost::query()->toBase()->where('id', $id)->first();
        }

        $query = fn() => RawPost::query()->toBase()->orderBy('id')->get();
        $calls = $this->commandCallsDuring($query);

        $this->assertSame(1, $calls['mget'] ?? 0);
    }

    #[DataProvider('warmReadShapes')]
    public function test_warm_reads_fetch_rows_without_extra_lookups(bool $direct, bool $freshScope): void
    {
        $this->skipWhenCommandStatsAreSharded();

        $query = $direct
            ? fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title
            : fn() => RawPost::query()->toBase()->orderBy('id')->get()->pluck('title')->all();
        $expected = $direct ? 'Post 1' : ['Post 1', 'Post 2', 'Post 3', 'Post 4'];
        $this->assertSame($expected, $query());
        if ($freshScope) {
            $this->app->forgetScopedInstances();
        }

        DB::flushQueryLog();
        DB::enableQueryLog();
        $calls = $this->commandCallsDuring(fn() => $this->assertSame($expected, $query()));
        DB::disableQueryLog();

        $this->assertSame([], DB::getQueryLog(), 'The warm read must be served from cache.');
        $this->assertSame(0, $calls['hget'] ?? 0);
        $this->assertSame(0, $calls['mget'] ?? 0);
    }

    public static function warmReadShapes(): array
    {
        return [
            'fresh scope, direct' => [true, true],
            'fresh scope, small list' => [false, true],
            'same scope, small list' => [false, false],
        ];
    }

    public function test_warm_membership_hits_do_not_resolve_cold_path_services(): void
    {
        $query = fn() => RawPost::query()->toBase()->orderBy('id')->get();
        $expected = $query()->map(static fn(\stdClass $row): array => (array) $row)->all();
        $this->app->forgetScopedInstances();

        $leases = 0;
        $repairs = 0;
        $this->app->resolving(BuildLeaseCoordinator::class, static function () use (&$leases): void {
            $leases++;
        });
        $this->app->resolving(RowRepairer::class, static function () use (&$repairs): void {
            $repairs++;
        });

        $actual = $query()->map(static fn(\stdClass $row): array => (array) $row)->all();

        $this->assertSame($expected, $actual);
        $this->assertSame(0, $leases);
        $this->assertSame(0, $repairs);
    }

    #[DataProvider('fullResultShapes')]
    public function test_unsupported_reads_run_sql_without_redis_commands(bool $joined): void
    {
        $this->skipWhenCommandStatsAreSharded();

        $query = $joined
            ? fn() => RawPost::query()->toBase()
                ->join('authors', 'authors.id', '=', 'posts.author_id')
                ->select('posts.id')
                ->orderBy('posts.id')
                ->get()
            : fn() => RawPost::query()->toBase()->select('title')->orderBy('id')->get();

        $query();

        $this->assertSame(
            [],
            $this->cacheQueryKeysWithField('m'),
            'a projection or join bypasses membership storage',
        );

        DB::flushQueryLog();
        DB::enableQueryLog();
        $calls = $this->commandCallsDuring($query);
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
        $this->assertSame([], $calls);
    }

    public static function fullResultShapes(): array
    {
        return ['projection' => [false], 'join' => [true]];
    }

    public function test_small_reads_keep_only_membership_without_extending_ttl(): void
    {
        $query = fn() => RawPost::query()->toBase()->orderBy('id')->get();
        $this->assertCount(4, $query());
        $entries = $this->cacheQueryKeysWithField('m');
        $this->assertCount(1, $entries);
        $this->assertSame([], $this->cacheQueryKeysWithField('r'));

        $entryKey = $entries[0];
        $redis = Redis::connection('normcache-test');
        $this->assertTrue((bool) $redis->expire($entryKey, 5));
        $before = (int) $redis->ttl($entryKey);
        $this->assertLessThanOrEqual(5, $before);

        $this->assertWarmCacheHit($query);

        $remaining = (int) $redis->ttl($entryKey);
        $this->assertGreaterThan(0, $remaining);
        $this->assertLessThanOrEqual($before, $remaining);
        $this->assertNotNull($this->cacheStore()->readHashField($entryKey, 'm'));
        $this->assertNull($this->cacheStore()->readHashField($entryKey, 'r'));
    }

    private function skipWhenCommandStatsAreSharded(): void
    {
        if (env('REDIS_CLUSTER') === 'true' || env('REDIS_CLUSTER') === true) {
            $this->markTestSkipped('A cluster MGET is split per hash tag, so the counts differ.');
        }
    }

    /**
     * Counts client round trips, not commands: Redis also attributes every
     * redis.call() inside a Lua script to its own INFO commandstats entry.
     * Scripts are invoked on the raw phpredis client and stay uncounted here,
     * which is what makes a zero count meaningful for the canonical route.
     *
     * @param  callable(): mixed  $callback
     * @return array<string, int>
     */
    private function commandCallsDuring(callable $callback): array
    {
        $connection = Redis::connection('normcache-test');
        $connection->setEventDispatcher($this->app->make('events'));
        $calls = [];

        $connection->listen(static function (CommandExecuted $event) use (&$calls): void {
            $command = strtolower($event->command);
            $calls[$command] = ($calls[$command] ?? 0) + 1;
        });

        try {
            $callback();
        } finally {
            $connection->unsetEventDispatcher();
        }

        return $calls;
    }
}
