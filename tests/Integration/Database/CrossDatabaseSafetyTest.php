<?php

namespace NormCache\Tests\Integration\Database;

use Illuminate\Database\Eloquent\Model;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Redis;
use Illuminate\Support\Facades\Schema;
use NormCache\Cache\BuildLeaseCoordinator;
use NormCache\Cache\CacheStateResolver;
use NormCache\Cache\QueryEntryRepository;
use NormCache\Events\QueryCacheHit;
use NormCache\Events\QueryCacheMiss;
use NormCache\Planning\QueryPlanner;
use NormCache\Tests\Concerns\NativeReadAssertions;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\TestCase;
use NormCache\Traits\Cacheable;
use NormCache\Values\CacheConfig;

class CacheSafetyModel extends Model
{
    use Cacheable;

    public $timestamps = false;

    protected $guarded = [];
}

final class CrossDatabaseSafetyTest extends TestCase
{
    use NativeReadAssertions;

    public function test_full_text_search_reuses_rows_and_refreshes_membership_after_a_write(): void
    {
        if (!in_array(DB::connection()->getDriverName(), ['mysql', 'mariadb', 'pgsql'], true)) {
            $this->markTestSkipped('Full-text search requires MySQL, MariaDB or PostgreSQL.');
        }

        Schema::create('review_articles', function (Blueprint $table): void {
            $table->id();
            $table->text('body');
            $table->fullText('body');
        });
        $model = (new CacheSafetyModel)->setTable('review_articles');

        try {
            $model->newQuery()->insert([
                ['id' => 1, 'body' => 'Laravel caching'],
                ['id' => 2, 'body' => 'Database queries'],
            ]);
            $search = fn() => $model->newQuery()->whereFullText('body', 'Laravel')->orderBy('id')->get();

            $this->assertSame([1], $search()->modelKeys());
            $this->assertWarmCacheHit($search);

            $model->newQuery()->whereKey(2)->update(['body' => 'Laravel queries']);

            $this->assertSame([1, 2], $search()->modelKeys());
            $this->assertWarmCacheHit($search);
        } finally {
            Schema::drop('review_articles');
        }
    }

    public function test_postgres_case_distinct_columns_keep_read_and_invalidation_identity(): void
    {
        if (DB::connection()->getDriverName() !== 'pgsql') {
            $this->markTestSkipped('Case-distinct quoted columns require PostgreSQL.');
        }

        Schema::create('review_case_items', function (Blueprint $table): void {
            $table->id();
            $table->integer('ID');
            $table->string('name');
        });
        $model = (new CacheSafetyModel)->setTable('review_case_items');

        try {
            $model->newQuery()->insert([
                ['id' => 1, 'ID' => 2, 'name' => 'First'],
                ['id' => 2, 'ID' => 1, 'name' => 'Second'],
            ]);
            $this->assertSame('Second', $model->newQuery()->findOrFail(2)->name);
            $this->assertSame(1, $model->newQuery()->where('ID', 2)->firstOrFail()->id);
            $this->assertSame('First', $model->newQuery()->findOrFail(1)->name);

            $model->newQuery()->where('ID', 2)->update(['name' => 'Changed']);

            $this->assertSame('Changed', $model->newQuery()->findOrFail(1)->name);
            $this->assertWarmCacheHit(fn() => $model->newQuery()->findOrFail(1));
        } finally {
            Schema::drop('review_case_items');
        }
    }

    protected function tearDown(): void
    {
        DB::statement('drop view if exists review_author_view');
        Schema::dropIfExists('review_children');

        parent::tearDown();
    }

    public function test_projection_order_by_position_preserves_database_result(): void
    {
        Author::create(['name' => 'Zulu']);
        Author::create(['name' => 'Alpha']);
        Author::query()->orderByRaw('1')->limit(1)->get();

        $query = fn() => Author::query()->select('name', 'id')->orderByRaw('1')->limit(1);
        $expected = $query()->withoutCache()->get()->toArray();
        $actual = $query()->get()->toArray();

        $this->assertSame($expected, $actual);
    }

    public function test_direct_pk_waiter_consumes_published_row(): void
    {
        $originalConfig = $this->app->make(CacheConfig::class);
        $this->app->instance(CacheConfig::class, CacheConfig::fromArray([
            ...config('normcache'),
            'stampede_wait_ms' => 50,
        ]));
        $this->app->forgetScopedInstances();

        $author = Author::create(['name' => 'Alice']);
        $query = Author::query()->whereKey($author->id)->limit(1)->toBase();
        $plan = app(QueryPlanner::class)->plan($query);
        $state = app(CacheStateResolver::class)->resolve($plan, 'u', 'unused');
        $lease = app(BuildLeaseCoordinator::class)->claim($plan, $state, 'u', 'unused');
        $row = DB::table('authors')->where('id', $author->id)->first();
        $redis = Redis::connection('normcache-test');
        $redis->setEventDispatcher($this->app->make('events'));
        $published = false;
        $redis->listen(function (CommandExecuted $event) use (&$published, $query, $plan, $state, $row, $lease): void {
            if (!$published && strtolower($event->command) === 'brpop') {
                $published = true;
                app(QueryEntryRepository::class)->publish($query, $plan, $state, [$row], $lease);
            }
        });
        Event::fake([QueryCacheHit::class, QueryCacheMiss::class]);

        DB::flushQueryLog();
        DB::enableQueryLog();
        try {
            $this->assertSame('Alice', Author::find($author->id)->name);
            $queries = DB::getQueryLog();
        } finally {
            DB::disableQueryLog();
            $redis->unsetEventDispatcher();
            $this->app->instance(CacheConfig::class, $originalConfig);
            $this->app->forgetScopedInstances();
        }

        $this->assertTrue($published);
        $this->assertSame([], $queries, 'The owner published and woke the waiter before its retry.');
        Event::assertDispatchedTimes(QueryCacheHit::class, 1);
        Event::assertNotDispatched(QueryCacheMiss::class);
    }

    public function test_explicit_invalidation_covers_a_new_cascade(): void
    {
        if (DB::connection()->getDriverName() === 'sqlite') {
            DB::statement('PRAGMA foreign_keys = ON');
        }

        $author = Author::create(['name' => 'Alice']);
        Schema::create('review_children', function (Blueprint $table): void {
            $table->id();
            $table->foreignId('author_id')->constrained('authors')->cascadeOnDelete();
        });
        $this->cacheStore()->increment($this->cacheKeys()->epoch());
        $this->app->forgetScopedInstances();
        $model = (new CacheSafetyModel)->setTable('review_children');
        $child = $model->newQuery()->create(['author_id' => $author->id]);
        $this->assertNotNull($model->newQuery()->find($child->id));

        $this->app->forgetScopedInstances();
        $author->delete();
        $this->cacheManager()->invalidate($model);

        $this->assertNull($model->newQuery()->withoutCache()->find($child->id));
        $this->assertNull($model->newQuery()->find($child->id));
    }

    public function test_without_cache_reads_the_view_on_every_call(): void
    {
        $author = Author::create(['name' => 'Before']);
        DB::statement('create view review_author_view as select * from authors');
        $model = (new CacheSafetyModel)->setTable('review_author_view');
        $read = fn() => $model->newQuery()->withoutCache()->find($author->id);

        $this->assertSame('Before', $read()->name);
        $this->assertSqlRead($read);
        $this->assertSame([], $this->cacheKeysMatching(':r:g'));
        $author->update(['name' => 'After']);
        $this->assertSame('After', $read()->name);
        $this->assertSqlRead($read);
    }
}
