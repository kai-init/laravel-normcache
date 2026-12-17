<?php

namespace NormCache\Tests\Integration\Database;

use Illuminate\Support\Facades\DB;
use Mockery;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\Fixtures\Models\UncachedPost;
use NormCache\Tests\TestCase;
use NormCache\Values\CacheConfig;

final class ReadInterceptionTest extends TestCase
{
    private int $postId;

    protected function setUp(): void
    {
        parent::setUp();

        $author = Author::query()->create(['name' => 'Author']);
        $this->postId = (int) DB::table('posts')->insertGetId([
            'title' => 'Cached',
            'views' => 7,
            'published' => true,
            'author_id' => $author->getKey(),
            'created_at' => now(),
            'updated_at' => now(),
        ]);
    }

    public function test_db_table_reads_always_execute_sql_and_create_no_cache_entry(): void
    {
        $cold = DB::table('posts')->where('id', $this->postId)->get();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $warm = DB::table('posts')->where('id', $this->postId)->get();
        DB::disableQueryLog();

        $this->assertInstanceOf(\stdClass::class, $cold[0]);
        $this->assertInstanceOf(\stdClass::class, $warm[0]);
        $this->assertNotSame($cold[0], $warm[0]);
        $this->assertSame((array) $cold[0], (array) $warm[0]);
        $this->assertCount(1, DB::getQueryLog());
        $this->assertSame([], $this->cacheKeysMatching(':q:'));
    }

    public function test_opted_in_eloquent_is_cached_but_traitless_and_unmarked_reads_are_live(): void
    {
        Post::query()->whereKey($this->postId)->firstOrFail();
        UncachedPost::query()->whereKey($this->postId)->firstOrFail();
        DB::query()->from('posts')->where('id', $this->postId)->first();

        DB::flushQueryLog();
        DB::enableQueryLog();

        Post::query()->whereKey($this->postId)->firstOrFail();
        $afterCached = count(DB::getQueryLog());
        UncachedPost::query()->whereKey($this->postId)->firstOrFail();
        DB::query()->from('posts')->where('id', $this->postId)->first();

        DB::disableQueryLog();

        $this->assertSame(0, $afterCached);
        $this->assertCount(2, DB::getQueryLog());
    }

    public function test_unobserved_direct_primary_key_hit_does_not_compile_sql(): void
    {
        $connection = DB::connection();
        $originalGrammar = $connection->getQueryGrammar();
        $originalConfig = $this->app->make(CacheConfig::class);
        $config = (array) config('normcache');
        $config['events'] = false;
        $this->app->instance(CacheConfig::class, CacheConfig::fromArray($config));
        $this->app->forgetScopedInstances();
        try {
            Post::query()->toBase()->where('id', $this->postId)->first();

            $grammar = Mockery::mock($originalGrammar::class, [$connection])->makePartial();
            $grammar->shouldNotReceive('compileSelect');
            $connection->setQueryGrammar($grammar);

            $this->assertSame($this->postId, Post::query()->toBase()->where('id', $this->postId)->first()->id);
        } finally {
            $connection->setQueryGrammar($originalGrammar);
            $this->app->instance(CacheConfig::class, $originalConfig);
            $this->app->forgetScopedInstances();
        }
    }

    public function test_before_callbacks_affect_identity_once_and_after_callbacks_see_hits(): void
    {
        $beforeCalls = 0;
        $afterCalls = 0;

        $run = function () use (&$beforeCalls, &$afterCalls) {
            return Post::query()->toBase()
                ->beforeQuery(function ($query) use (&$beforeCalls) {
                    $beforeCalls++;
                    $query->where('views', 7);
                })
                ->afterQuery(function ($rows) use (&$afterCalls) {
                    $afterCalls++;

                    return $rows;
                })
                ->where('id', $this->postId)
                ->get();
        };

        $run();
        $run();

        $this->assertSame(2, $beforeCalls);
        $this->assertSame(2, $afterCalls);
    }

    public function test_exists_runs_native_sql_and_conditional_variants_delegate_to_it(): void
    {
        $query = fn() => Post::query()->toBase()->where('id', $this->postId);

        $this->assertTrue($query()->exists());

        DB::flushQueryLog();
        DB::enableQueryLog();

        $this->assertTrue($query()->exists());
        $this->assertFalse($query()->doesntExist());
        $this->assertTrue($query()->existsOr(fn() => false));

        DB::disableQueryLog();

        $this->assertCount(3, DB::getQueryLog());
    }

    public function test_exists_bypass_uses_the_requested_read_or_write_connection(): void
    {
        $connection = DB::connection();
        $originalReadPdo = $connection->getRawReadPdo();
        $connection->setReadPdo(static function (): never {
            throw new \RuntimeException('The read replica was used.');
        });

        try {
            $this->assertTrue(Post::query()->toBase()->where('id', $this->postId)->useWritePdo()->exists());
            $this->expectException(\RuntimeException::class);
            $this->expectExceptionMessage('The read replica was used.');
            Post::query()->toBase()->where('id', $this->postId)->withoutCache()->exists();
        } finally {
            $connection->setReadPdo($originalReadPdo);
        }
    }

    public function test_explicit_read_alias_neither_populates_nor_reads_primary_cache(): void
    {
        $connection = DB::connection();
        if ($connection->getDriverName() !== 'sqlite') {
            $this->markTestSkipped('This test uses a separate in-memory SQLite replica.');
        }

        $replica = new \PDO('sqlite::memory:');
        $replica->exec('create table posts (id integer primary key, title text not null, deleted_at text null)');
        $replica->prepare('insert into posts (id, title) values (?, ?)')->execute([$this->postId, 'Replica']);

        DB::extend('testing', static fn() => (clone $connection)->setReadPdo($replica));
        try {
            $read = fn() => Post::on('testing::read')->findOrFail($this->postId);
            $primary = fn() => Post::query()->findOrFail($this->postId);

            $this->assertSame('Replica', $read()->title);
            $this->assertSame([], $this->cacheKeysMatching(':r:g'));
            $this->assertSame('Cached', $primary()->title);
            $this->assertWarmCacheHit($primary);
            $this->assertSame('Replica', $read()->title);
        } finally {
            DB::purge('testing::read');
            DB::forgetExtension('testing');
        }
    }

    public function test_sparse_column_selection_uses_native_projection(): void
    {
        $columns = [1 => 'title'];
        $result = Post::query()->whereKey($this->postId)->get($columns)->firstOrFail();

        $this->assertSame(['title' => 'Cached'], $result->getAttributes());
        $this->assertSame([], $this->cacheKeysMatching(':r:g'));
    }

    public function test_sparse_wildcard_selection_reuses_the_canonical_row(): void
    {
        $query = fn() => Post::query()->whereKey($this->postId)->firstOrFail([1 => '*']);

        $this->assertSame('Cached', $query()->title);
        $this->assertWarmCacheHit($query);
    }

    public function test_exists_cannot_poison_the_canonical_primary_key_row(): void
    {
        $query = fn() => Post::query()->toBase()->where('id', $this->postId);

        $this->assertTrue($query()->exists());
        $row = $query()->first();

        $this->assertInstanceOf(\stdClass::class, $row);
        $this->assertSame('Cached', $row->title);
    }

    public function test_count_cannot_poison_the_canonical_primary_key_row(): void
    {
        $query = fn() => Post::query()->toBase()->where('id', $this->postId);

        $this->assertSame(1, $query()->count());
        $row = $query()->first();

        $this->assertInstanceOf(\stdClass::class, $row);
        $this->assertSame('Cached', $row->title);
    }

    public function test_explicit_and_execution_safety_bypasses_remain_live(): void
    {
        Post::query()->toBase()->where('id', $this->postId)->get();

        DB::flushQueryLog();
        DB::enableQueryLog();

        Post::query()->toBase()->where('id', $this->postId)->withoutCache()->get();
        Post::query()->toBase()->where('id', $this->postId)->useWritePdo()->get();
        DB::transaction(fn() => Post::query()->toBase()->where('id', $this->postId)->get());

        DB::disableQueryLog();

        $this->assertCount(3, DB::getQueryLog());
    }
}
