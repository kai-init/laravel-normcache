<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Database\Events\QueryExecuted;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use Illuminate\Support\Facades\Schema;
use NormCache\Cache\CacheRuntime;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Concerns\NativeReadAssertions;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\UuidItem;
use NormCache\Tests\TestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class IdsFirstReadTest extends TestCase
{
    use NativeReadAssertions;

    public function test_cold_membership_fetches_ids_then_entities(): void
    {
        $first = Author::create(['name' => 'First']);
        $second = Author::create(['name' => 'Second']);
        $query = fn() => Author::orderByDesc('id')->get();

        [$rows, $queries] = $this->observe($query);

        $this->assertSame([$second->id, $first->id], $rows->modelKeys());
        $this->assertCount(2, $queries);
        $this->assertSame(Author::select('id')->orderByDesc('id')->toSql(), $queries[0]['query']);
        $this->assertStringContainsString('where ' . DB::connection()->getQueryGrammar()->wrap('id') . ' in (', $queries[1]['query']);
        $this->assertIntegerPrimaryKeyBatch($queries[1], [$second->id, $first->id]);
        $this->assertWarmCacheHit($query);
    }

    public function test_new_membership_reuses_entities_from_another_query(): void
    {
        $first = Author::create(['name' => 'First']);
        $second = Author::create(['name' => 'Second']);
        Author::orderBy('id')->get();
        $query = fn() => Author::where('id', '>=', $first->id)->orderByDesc('id')->get();

        [$rows, $queries] = $this->observe($query);

        $this->assertSame([$second->id, $first->id], $rows->modelKeys());
        $this->assertCount(1, $queries);
        $this->assertStringStartsWith('select ' . DB::connection()->getQueryGrammar()->wrap('id'), $queries[0]['query']);
        $this->assertWarmCacheHit($query);
    }

    public function test_only_uncached_entities_are_fetched_after_ids(): void
    {
        $first = Author::create(['name' => 'First']);
        $second = Author::create(['name' => 'Second']);
        Author::find($first->id);

        [$rows, $queries] = $this->observe(fn() => Author::orderByDesc('id')->get());

        $this->assertSame([$second->id, $first->id], $rows->modelKeys());
        $this->assertCount(2, $queries);
        $this->assertIntegerPrimaryKeyBatch($queries[1], [$second->id]);
    }

    public function test_id_query_retains_alias_filters_order_and_pagination(): void
    {
        Author::create(['name' => 'Skip']);
        $first = Author::create(['name' => 'Match A']);
        $second = Author::create(['name' => 'Match B']);
        Author::create(['name' => 'Match C']);
        $query = fn() => Author::from('authors as a')->select('a.*')
            ->where('a.name', 'like', 'Match%')->orderByDesc('a.name')->offset(1)->limit(2)->get();

        [$rows, $queries] = $this->observe($query);

        $this->assertSame([$second->id, $first->id], $rows->modelKeys());
        $this->assertCount(2, $queries);
        $this->assertStringContainsString('limit 2 offset 1', $queries[0]['query']);
        $this->assertSame(['Match%'], $queries[0]['bindings']);
        $this->assertIntegerPrimaryKeyBatch($queries[1], [$second->id, $first->id]);
        $this->assertStringNotContainsString('offset', $queries[1]['query']);
        $this->assertWarmCacheHit($query);
    }

    public function test_empty_membership_needs_only_the_id_query(): void
    {
        $query = fn() => Author::orderBy('id')->get();

        [$rows, $queries] = $this->observe($query);

        $this->assertTrue($rows->isEmpty());
        $this->assertCount(1, $queries);
        $this->assertStringStartsWith('select ' . DB::connection()->getQueryGrammar()->wrap('id'), $queries[0]['query']);
        $this->assertWarmCacheHit($query);
    }

    public function test_both_id_and_entity_queries_use_the_write_connection(): void
    {
        $author = Author::create(['name' => 'Primary']);
        $connection = DB::connection();
        $readPdo = $connection->getRawReadPdo();
        $connection->setReadPdo(static function (): never {
            throw new \RuntimeException('The replica must not serve cache fills.');
        });

        try {
            [$rows, $queries] = $this->observe(fn() => Author::orderBy('id')->get());
        } finally {
            $connection->setReadPdo($readPdo);
        }

        $this->assertSame([$author->id], $rows->modelKeys());
        $this->assertCount(2, $queries);
        $this->assertSame(Author::orderBy('id')->withoutCache()->get()->toArray(), $rows->toArray());
    }

    public function test_string_keys_reuse_existing_entities(): void
    {
        UuidItem::create(['id' => 'a:{}', 'name' => 'A']);
        UuidItem::create(['id' => '42', 'name' => 'B']);
        UuidItem::find('42');

        [$rows, $queries] = $this->observe(fn() => UuidItem::orderByDesc('name')->get());

        $this->assertSame(['42', 'a:{}'], $rows->modelKeys());
        $this->assertCount(2, $queries);
        $this->assertSame(['a:{}'], $queries[1]['bindings']);
    }

    public function test_raw_positional_ordering_keeps_the_original_select_list(): void
    {
        Author::create(['name' => 'Zulu']);
        $alpha = Author::create(['name' => 'Alpha']);
        $query = fn() => Author::orderByRaw('2')->limit(1)->get();

        [$rows, $queries] = $this->observe($query);

        $this->assertSame([$alpha->id], $rows->modelKeys());
        $this->assertCount(1, $queries);
        $this->assertStringStartsWith('select *', $queries[0]['query']);
        $this->assertSame([], $this->cacheQueryKeysWithField('m'));
        $this->assertSqlRead($query);
    }

    public function test_write_between_ids_and_entities_discards_the_old_membership(): void
    {
        $author = Author::create(['name' => 'Before']);
        $changed = false;
        DB::listen(function ($event) use ($author, &$changed): void {
            if (!$changed && str_starts_with($event->sql, 'select ' . DB::connection()->getQueryGrammar()->wrap('id'))) {
                $changed = true;
                $author->update(['name' => 'After']);
            }
        });
        $query = fn() => Author::where('name', 'Before')->get();

        $this->assertTrue($query()->isEmpty());
        $this->assertTrue($changed);
        $this->assertSame([], $this->cacheQueryKeysWithField('m'));
        $this->assertSame([], $this->cacheKeysMatching(':build:'));
        $this->assertTrue($query()->isEmpty());
        $this->assertWarmCacheHit($query);
    }

    public function test_write_after_ids_rejects_even_a_fully_cached_entity_set(): void
    {
        $author = Author::create(['name' => 'Before']);
        Author::find($author->id);
        $changed = false;
        DB::listen(function ($event) use (&$changed): void {
            if (!$changed && str_starts_with($event->sql, 'select ' . DB::connection()->getQueryGrammar()->wrap('id'))) {
                $changed = true;
                Author::create(['name' => 'After']);
            }
        });

        [$rows, $queries] = $this->observe(fn() => Author::orderBy('id')->get());

        $this->assertSame(['Before', 'After'], $rows->pluck('name')->all());
        $this->assertTrue($changed);
        $this->assertStringStartsWith('select *', $queries[array_key_last($queries)]['query']);
        $this->assertSame([], $this->cacheQueryKeysWithField('m'));
    }

    public function test_vanished_entity_falls_back_without_publishing_incomplete_membership(): void
    {
        $author = Author::create(['name' => 'Before']);
        $deleted = false;
        DB::listen(function ($event) use ($author, &$deleted): void {
            if (!$deleted && str_starts_with($event->sql, 'select ' . DB::connection()->getQueryGrammar()->wrap('id'))) {
                $deleted = true;
                DB::table('authors')->where('id', $author->id)->delete();
            }
        });

        $this->assertTrue(Author::orderBy('id')->get()->isEmpty());
        $this->assertTrue($deleted);
        $this->assertSame([], $this->cacheQueryKeysWithField('m'));
        $this->assertSame([], $this->cacheKeysMatching(':build:'));
    }

    #[DataProvider('failedTwoPhaseSelects')]
    public function test_two_phase_database_failure_propagates_once_and_releases_the_build_lease(int $failedSelect): void
    {
        Author::create(['name' => 'Present']);
        $failure = new \RuntimeException('The database query failed.');
        $selects = 0;
        $active = true;
        DB::connection()->beforeExecuting(static function (string $sql) use ($failure, $failedSelect, &$selects, &$active): void {
            if ($active && str_starts_with(strtolower(ltrim($sql)), 'select') && str_contains($sql, 'authors')) {
                $selects++;
                if ($selects === $failedSelect) {
                    throw $failure;
                }
            }
        });

        try {
            Author::orderBy('id')->get();
            $this->fail('Expected the database error to propagate.');
        } catch (\RuntimeException $exception) {
            $this->assertSame($failure, $exception);
        } finally {
            $active = false;
        }

        $this->assertSame($failedSelect, $selects);
        $this->assertTrue($this->app->make(CacheRuntime::class)->available());
        $this->assertSame([], $this->cacheKeysMatching(':build:'));
    }

    public static function failedTwoPhaseSelects(): array
    {
        return ['ID query' => [1], 'missing row query' => [2]];
    }

    public function test_two_phase_redis_failure_falls_back_to_sql_and_releases_the_build_lease(): void
    {
        $author = Author::create(['name' => 'Present']);
        $manager = Redis::getFacadeRoot();
        $manager->enableEvents();
        $redis = Redis::connection('normcache-test');
        $redis->setEventDispatcher($this->app->make('events'));
        $afterIds = false;
        DB::listen(static function (QueryExecuted $event) use (&$afterIds): void {
            if (str_starts_with(strtolower(ltrim($event->sql)), 'select') && str_contains($event->sql, 'authors')) {
                $afterIds = true;
            }
        });
        $redis->listen(static function (CommandExecuted $event) use (&$afterIds): void {
            if ($afterIds && strtolower($event->command) === 'mget') {
                throw new \RuntimeException('The Redis row fetch failed.');
            }
        });

        try {
            [$rows, $queries] = $this->observe(fn() => Author::orderBy('id')->get());
        } finally {
            $manager->disableEvents();
            Redis::connection('normcache-test')->unsetEventDispatcher();
        }

        $this->assertSame([$author->id], $rows->modelKeys());
        $this->assertCount(2, $queries);
        $this->assertFalse($this->app->make(CacheRuntime::class)->available());
        $this->assertSame([], $this->cacheKeysMatching(':build:'));
    }

    public function test_a_failed_publish_discards_rows_assembled_before_a_write(): void
    {
        $first = Author::create(['name' => 'Before']);
        Author::create(['name' => 'Second']);
        Author::findOrFail($first->id);

        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'authors');
        $versionKey = $this->cacheKeys()->version($table);
        $changed = false;
        DB::listen(function (QueryExecuted $event) use ($first, $versionKey, &$changed): void {
            $sql = strtolower($event->sql);
            if (!$changed && str_starts_with($sql, 'select *') && str_contains($sql, 'authors') && str_contains($sql, ' in (')) {
                $changed = true;
                $first->update(['name' => 'After']);
                $this->deleteCacheKeys($versionKey);
                $this->writeCacheField($versionKey, 'broken', 'counter');
            }
        });

        $rows = Author::orderBy('id')->get();

        $this->assertTrue($changed);
        $this->assertSame(['After', 'Second'], $rows->pluck('name')->all());
        $this->assertSame([], $this->cacheKeysMatching(':build:'));
    }

    public function test_an_overridden_table_does_not_use_the_models_primary_key_for_normalization(): void
    {
        Schema::create('author_report', function (Blueprint $table): void {
            $table->id('row_id');
            $table->integer('id');
            $table->string('name');
        });
        DB::table('author_report')->insert([
            ['id' => 10, 'name' => 'First'],
            ['id' => 10, 'name' => 'Second'],
        ]);

        [$rows, $queries] = $this->observe(fn() => Author::from('author_report')->orderBy('row_id')->get());

        $this->assertSame(['First', 'Second'], $rows->pluck('name')->all());
        $this->assertCount(1, $queries);
        $this->assertSame([], $this->cacheQueryKeysWithField('m'));
    }

    private function observe(callable $query): array
    {
        DB::flushQueryLog();
        DB::enableQueryLog();

        try {
            return [$query(), DB::getQueryLog()];
        } finally {
            DB::disableQueryLog();
        }
    }
}
