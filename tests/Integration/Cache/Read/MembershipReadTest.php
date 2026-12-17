<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use NormCache\Facades\NormCache;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Values\TableIdentity;

final class MembershipReadTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $author = Author::query()->create(['name' => 'Author']);
        $rows = [];

        for ($index = 1; $index <= 128; $index++) {
            $rows[] = [
                'title' => str_repeat('x', 240) . $index,
                'views' => $index,
                'published' => true,
                'author_id' => $author->getKey(),
                'created_at' => now(),
                'updated_at' => now(),
            ];
        }

        RawPost::query()->toBase()->insert($rows);
    }

    public function test_medium_reads_keep_only_membership_without_extending_ttl(): void
    {
        $query = $this->cachedQuery();
        $cold = $query();
        $this->assertCount(128, $cold);
        $entryKey = $this->membershipKey();
        $this->assertNull($this->cacheStore()->readHashField($entryKey, 'r'));

        $redis = Redis::connection('normcache-test');
        $this->assertTrue((bool) $redis->expire($entryKey, 20));
        $before = (int) $redis->ttl($entryKey);
        $this->assertLessThanOrEqual(20, $before);

        DB::flushQueryLog();
        DB::enableQueryLog();
        $warm = $query();
        DB::disableQueryLog();

        $this->assertSame([], DB::getQueryLog());
        $this->assertCount(128, $warm);
        $this->assertSame($cold->pluck('title', 'id')->all(), $warm->pluck('title', 'id')->all());
        $this->assertSame([$entryKey], $this->cacheQueryKeysWithField('m'));
        $this->assertNull($this->cacheStore()->readHashField($entryKey, 'r'));
        $remaining = (int) $redis->ttl($entryKey);
        $this->assertGreaterThan(0, $remaining);
        $this->assertLessThanOrEqual($before, $remaining);
    }

    public function test_missing_canonical_row_is_selectively_repaired_in_membership_order(): void
    {
        $query = $this->cachedQuery();
        $expected = $query()->pluck('id')->all();
        $entryKey = $this->membershipKey();
        $missingId = $expected[63];
        $this->deleteCacheKeys($this->cacheKeys()->row(
            $this->postsIdentity(),
            $this->cacheStore()->getRaw($this->cacheKeys()->generation($this->postsIdentity())) ?? '0',
            'i:' . $missingId,
        ));

        DB::flushQueryLog();
        DB::enableQueryLog();
        $actual = $query()->pluck('id')->all();
        $queries = DB::getQueryLog();
        DB::disableQueryLog();

        $this->assertSame($expected, $actual);
        $this->assertCount(1, $queries);
        $this->assertIntegerPrimaryKeyBatch($queries[0], [$missingId]);
        $this->assertStringContainsString(' in (', $queries[0]['query']);
        $this->assertSame([], $this->cacheQueryKeysWithField('r'));
        $this->assertSame($entryKey, $this->membershipKey());
    }

    public function test_public_table_invalidation_prevents_stale_membership_data(): void
    {
        $query = $this->cachedQuery();
        $this->assertSame(str_repeat('x', 240) . '1', $query()->first()->title);
        $this->assertCount(1, $this->cacheQueryKeysWithField('m'));
        $this->assertWarmCacheHit($query);
        DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");

        NormCache::invalidate(['posts']);

        DB::flushQueryLog();
        DB::enableQueryLog();
        $fresh = $query();
        $queries = DB::getQueryLog();
        DB::disableQueryLog();

        $this->assertNotSame([], $queries);
        $this->assertSame('Changed', $fresh->first()->title);
    }

    private function cachedQuery(): callable
    {
        return fn() => RawPost::query()->toBase()->orderBy('id')->get();
    }

    private function membershipKey(): string
    {
        $key = $this->cacheQueryKeysWithField('m')[0] ?? null;
        $this->assertIsString($key);

        return $key;
    }

    private function postsIdentity(): TableIdentity
    {
        $identity = $this->app->make(TableIdentityResolver::class)
            ->resolve(DB::connection(), 'posts');
        $this->assertNotNull($identity);

        return $identity;
    }
}
