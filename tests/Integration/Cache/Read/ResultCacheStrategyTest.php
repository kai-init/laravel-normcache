<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;

final class ResultCacheStrategyTest extends TestCase
{
    private int $authorId;

    protected function setUp(): void
    {
        parent::setUp();

        $author = Author::query()->create(['name' => 'Author']);
        $this->authorId = (int) $author->getKey();

        foreach (range(1, 6) as $index) {
            RawPost::query()->toBase()->insert([
                'title' => "Post {$index}",
                'views' => $index * 10,
                'published' => $index !== 5,
                'metadata' => json_encode(['index' => $index]),
                'author_id' => $author->getKey(),
                'created_at' => now(),
                'updated_at' => now(),
            ]);
        }
    }

    public function test_filtered_list_uses_normalized_cache(): void
    {
        $query = fn() => RawPost::query()->toBase()
            ->where('published', true)
            ->where(function ($query): void {
                $query->whereBetween('views', [10, 60])
                    ->where(function ($query): void {
                        $query->where('title', 'like', 'Post%')
                            ->orWhereNull('metadata');
                    });
            })
            ->orderByDesc('views')
            ->orderBy('id')
            ->limit(4)
            ->get();

        $cold = $query();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $warm = $query();
        DB::disableQueryLog();

        $this->assertSame(
            $cold->map(static fn(object $row): array => (array) $row)->all(),
            $warm->map(static fn(object $row): array => (array) $row)->all(),
        );
        $this->assertSame([], DB::getQueryLog());
    }

    public function test_simple_pagination_keeps_the_lookahead_row_when_warm(): void
    {
        foreach (range(1, 45) as $index) {
            RawPost::query()->toBase()->insert([
                'title' => "Extra {$index}",
                'views' => $index,
                'published' => true,
                'author_id' => $this->authorId,
                'created_at' => now(),
                'updated_at' => now(),
            ]);
        }

        $query = fn() => RawPost::query()->toBase()
            ->orderBy('id')
            ->simplePaginate(50);

        $cold = $query();

        $this->assertCount(50, $cold->items());
        $this->assertTrue($cold->hasMorePages());
        $this->assertCount(1, $this->cacheQueryKeysWithField('m'));

        DB::flushQueryLog();
        DB::enableQueryLog();
        $warm = $query();
        DB::disableQueryLog();

        $this->assertCount(50, $warm->items());
        $this->assertTrue($warm->hasMorePages());
        $this->assertSame([], DB::getQueryLog());
    }

    public function test_filtered_ordered_eloquent_list_is_served_warm_without_sql(): void
    {
        $query = fn() => Post::query()
            ->where('published', true)
            ->orderByDesc('views')
            ->limit(3)
            ->get();

        $cold = $query();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $warm = $query();
        DB::disableQueryLog();

        $this->assertSame($cold->modelKeys(), $warm->modelKeys());
        $this->assertSame([], DB::getQueryLog());
    }

    public function test_write_invalidates_membership_and_the_changed_row(): void
    {
        $query = fn() => RawPost::query()->toBase()
            ->where('published', true)
            ->orderBy('id')
            ->limit(4)
            ->get();

        $before = $query();
        $id = (int) $before->first()->id;
        RawPost::query()->toBase()->where('id', $id)->update(['title' => 'Changed']);

        DB::flushQueryLog();
        DB::enableQueryLog();
        $after = $query();
        DB::disableQueryLog();

        $this->assertSame('Changed', $after->firstWhere('id', $id)->title);
        $this->assertCount(2, DB::getQueryLog());
        $this->assertIntegerPrimaryKeyBatch(DB::getQueryLog()[1], [$id]);
    }

    public function test_tag_flush_invalidates_membership(): void
    {
        $query = fn() => RawPost::query()->toBase()
            ->where('published', true)
            ->orderBy('id')
            ->limit(4)
            ->tag('homepage')
            ->get();

        $query();
        $query();
        $this->assertTrue($this->cacheManager()->flushTag('homepage'));

        DB::flushQueryLog();
        DB::enableQueryLog();
        $query();
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_unrelated_writes_preserve_filtered_membership_but_without_cache_still_runs_sql(): void
    {
        $query = fn() => RawPost::query()->toBase()
            ->where('published', true)
            ->orderBy('id')
            ->limit(4);
        $read = fn() => $query()->get()->pluck('id')->all();
        $expected = $read();
        $this->assertCount(4, $expected);
        $this->assertWarmCacheHit($read);

        Author::query()->toBase()->update(['name' => 'Changed']);

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame($expected, $read());
        $this->assertSame([], DB::getQueryLog());
        $this->assertSame($expected, $query()->withoutCache()->get()->pluck('id')->all());
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
        $this->assertSame($query()->toSql(), DB::getQueryLog()[0]['query']);
    }

    public function test_query_ttl_applies_to_membership(): void
    {
        RawPost::query()->toBase()
            ->where('published', true)
            ->orderBy('id')
            ->limit(4)
            ->ttl(30)
            ->get();

        $connection = Redis::connection('normcache-test');
        $membershipKey = $this->cacheQueryKeysWithField('m')[0];
        $membershipTtl = (int) $connection->ttl($membershipKey);

        $this->assertGreaterThan(0, $membershipTtl);
        $this->assertLessThanOrEqual(30, $membershipTtl);
    }
}
