<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use NormCache\Cache\CacheRuntime;
use NormCache\Facades\NormCache;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Values\TableIdentity;

final class MembershipStalenessTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $author = Author::query()->create(['name' => 'Author']);

        for ($i = 0; $i < 3; $i++) {
            RawPost::query()->toBase()->insert([
                'title' => 'Post ' . $i,
                'views' => $i,
                'published' => true,
                'author_id' => $author->getKey(),
                'created_at' => '2026-07-30 00:00:00',
                'updated_at' => '2026-07-30 00:00:00',
            ]);
        }
    }

    public function test_a_membership_is_not_served_after_a_global_epoch_flush(): void
    {
        $this->warmMembership();

        NormCache::flushAll();

        $this->assertServedFromDatabase();
    }

    public function test_a_membership_written_against_a_superseded_version_is_never_served(): void
    {
        $this->warmMembership();
        $membershipKey = $this->cacheQueryKeysWithField('m')[0] ?? null;
        $this->assertIsString($membershipKey);

        $this->cacheStore()->increment($this->cacheKeys()->version($this->postsIdentity()));

        $this->assertServedFromDatabase();

        $this->assertSame([$membershipKey], $this->cacheQueryKeysWithField('m'));
        $this->assertSame(
            $this->cacheStore()->getRaw($this->cacheKeys()->version($this->postsIdentity())),
            $this->cacheStore()->readHashField($membershipKey, 'v'),
        );
    }

    public function test_stale_wide_membership_does_not_make_an_extra_bulk_row_read(): void
    {
        if (config('database.redis.client') !== 'predis' || in_array(env('REDIS_CLUSTER'), [true, 'true'], true)) {
            $this->markTestSkipped('Count native MGET calls on the standalone Predis connection.');
        }

        Author::insert(array_map(
            static fn(int $id): array => ['id' => $id, 'name' => 'Before'],
            range(1000000000, 1000000256),
        ));
        $read = fn() => Author::orderByDesc('id')->get();
        $this->assertCount(258, $read());
        $this->assertSame([], $this->cacheQueryKeysWithField('r'));
        DB::table('authors')->where('id', 1000000256)->update(['name' => 'After']);
        NormCache::flushAll();

        $redis = Redis::connection('normcache-test');
        $redis->setEventDispatcher($this->app->make('events'));
        $rowReads = 0;
        $redis->listen(static function (CommandExecuted $event) use (&$rowReads): void {
            if (strtolower($event->command) === 'mget'
                && str_contains(json_encode($event->parameters, JSON_THROW_ON_ERROR), ':r:g')) {
                $rowReads++;
            }
        });
        try {
            $this->assertSame('After', $read()->first()->name);
        } finally {
            $redis->unsetEventDispatcher();
        }

        $this->assertSame(1, $rowReads, 'Only the rebuild may bulk-load rows.');
        $this->assertWarmCacheHit($read);
    }

    public function test_future_epoch_wide_membership_skips_bulk_row_mget_when_it_does_not_match_redis(): void
    {
        if (config('database.redis.client') !== 'predis' || in_array(env('REDIS_CLUSTER'), [true, 'true'], true)) {
            $this->markTestSkipped('Count native MGET calls on the standalone Predis connection.');
        }

        Author::insert(array_map(
            static fn(int $id): array => ['id' => $id, 'name' => 'Before'],
            range(1000000000, 1000000256),
        ));
        $read = fn() => Author::orderByDesc('id')->get();
        $this->assertCount(258, $read());
        $entryKey = $this->cacheQueryKeysWithField('m')[0] ?? null;
        $this->assertIsString($entryKey);
        $raw = (string) $this->cacheStore()->readHashField($entryKey, 'm');
        $this->writeCacheField($entryKey, 'm', str_replace('"ep":"0"', '"ep":"99"', $raw));

        $redis = Redis::connection('normcache-test');
        $redis->setEventDispatcher($this->app->make('events'));
        $rowReads = 0;
        $redis->listen(static function (CommandExecuted $event) use (&$rowReads): void {
            if (strtolower($event->command) === 'mget'
                && str_contains(json_encode($event->parameters, JSON_THROW_ON_ERROR), ':r:g')) {
                $rowReads++;
            }
        });
        try {
            $this->assertCount(258, $read());
        } finally {
            $redis->unsetEventDispatcher();
        }

        $this->assertSame(1, $rowReads, 'Mismatched higher-epoch membership must not do an extra bulk row read.');
        $this->assertSame('0', $this->app->make(CacheRuntime::class)->epoch());
    }

    private function warmMembership(): void
    {
        $query = $this->membershipQuery();
        $query();
        $this->assertWarmCacheHit($query);
    }

    private function membershipQuery(): callable
    {
        return static fn() => RawPost::query()->toBase()->orderBy('id')->get();
    }

    private function assertServedFromDatabase(): void
    {
        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->membershipQuery()();
        $queries = DB::getQueryLog();
        DB::disableQueryLog();

        $this->assertNotSame([], $queries);
    }

    private function postsIdentity(): TableIdentity
    {
        $identity = $this->app->make(TableIdentityResolver::class)
            ->resolve(DB::connection(), 'posts');
        $this->assertNotNull($identity);

        return $identity;
    }
}
