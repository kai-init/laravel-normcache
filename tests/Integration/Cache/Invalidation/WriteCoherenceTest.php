<?php

namespace NormCache\Tests\Integration\Cache\Invalidation;

use Illuminate\Database\Connection;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use Illuminate\Support\Facades\Schema;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\TestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class WriteCoherenceTest extends TestCase
{
    public function test_sqlite_replacement_conflicts_invalidate_overwritten_and_displaced_rows(): void
    {
        if (DB::connection()->getDriverName() !== 'sqlite') {
            $this->markTestSkipped('Requires SQLite constraint conflict policies.');
        }

        DB::statement('create table replacements (id integer primary key on conflict replace, name text unique on conflict replace)');
        $model = (new Author)->setTable('replacements');
        $model->newQuery()->insert([['id' => 1, 'name' => 'First'], ['id' => 2, 'name' => 'Second']]);
        $read = static fn() => $model->newQuery()->find(1)?->name;
        $this->assertWarmValue(DB::connection(), $read, 'First');

        $model->newQuery()->insert(['id' => 1, 'name' => 'Changed']);
        $this->assertWarmValue(DB::connection(), $read, 'Changed');

        $model->newQuery()->toBase()->where('id', 2)->update(['name' => 'Changed']);
        $this->assertNull($read());
    }

    public function test_json_selector_update_refreshes_the_affected_model_row(): void
    {
        if (!in_array(DB::connection()->getDriverName(), ['sqlite', 'mysql', 'mariadb'], true)) {
            $this->markTestSkipped('Uses the SQLite and MySQL-family JSON selector grammar.');
        }

        Schema::create('json_authors', static function (Blueprint $table): void {
            $table->id();
            $table->json('meta');
            $table->string('name');
        });

        $model = (new Author)->setTable('json_authors');
        $table = DB::table('json_authors');
        $table->insert([
            ['id' => 42, 'meta' => '{"external.id":7}', 'name' => 'Before'],
            ['id' => 7, 'meta' => '{"external.id":8}', 'name' => 'Unchanged'],
        ]);

        $read = static fn(): string => $model->newQuery()->findOrFail(42)->name;
        $this->assertWarmValue(DB::connection(), $read, 'Before');

        $this->assertSame(1, $model->newQuery()->toBase()
            ->where('meta->external.id', 7)
            ->update(['name' => 'After']));

        $this->assertSame('After', $table->where('id', 42)->value('name'));
        $this->assertWarmValue(DB::connection(), $read, 'After');
    }

    public function test_retargeted_write_cannot_use_the_original_models_primary_key(): void
    {
        Schema::create('alternate_authors', static function (Blueprint $table): void {
            $table->id('item_key');
            $table->unsignedBigInteger('id');
            $table->string('name');
        });
        DB::table('alternate_authors')->insert([
            ['item_key' => 42, 'id' => 7, 'name' => 'Before'],
            ['item_key' => 7, 'id' => 99, 'name' => 'Unchanged'],
        ]);

        $target = (new Author)->setTable('alternate_authors')->setKeyName('item_key');
        $read = static fn(): string => $target->newQuery()->findOrFail(42)->name;
        $this->assertWarmValue(DB::connection(), $read, 'Before');

        $this->assertSame(1, Author::query()->toBase()
            ->from('alternate_authors')
            ->where('id', 7)
            ->update(['name' => 'After']));

        $this->assertWarmValue(DB::connection(), $read, 'After');
    }

    public static function writeKinds(): array
    {
        return ['automatic' => [false], 'explicit rows' => [true]];
    }

    #[DataProvider('writeKinds')]
    public function test_write_is_invalidated_when_cache_is_enabled_before_commit(bool $manual): void
    {
        $author = Author::query()->create(['name' => 'Before']);
        $id = $author->getKey();
        $writer = DB::connection();
        $peer = $this->sharedConnection();
        $read = static fn(): string => Author::on($peer->getName())->findOrFail($id)->name;
        $versionKey = $this->versionKey($writer);
        $before = (int) $this->cacheStore()->getRaw($versionKey);

        try {
            $this->assertTrue($this->cacheManager()->disableCache());
            $writer->beginTransaction();
            if ($manual) {
                $writer->table('authors')->where('id', $id)->update(['name' => 'After']);
                $this->assertTrue($this->cacheManager()->invalidateRows($author, [$id]));
            } else {
                $author->newQuery()->whereKey($id)->update(['name' => 'After']);
            }
            $this->assertSame($before, (int) $this->cacheStore()->getRaw($versionKey));

            $this->cacheStore()->enableCache($this->cacheKeys()->epoch(), $this->cacheKeys()->disabled());
            $this->app->forgetScopedInstances();
            $this->assertWarmValue($peer, $read, 'Before');

            $writer->commit();
            $this->assertSame($before + 1, (int) $this->cacheStore()->getRaw($versionKey));
            $this->assertWarmValue($peer, $read, 'After');
        } finally {
            if ($writer->transactionLevel() > 0) {
                $writer->rollBack();
            }
            DB::purge($peer->getName());
        }
    }

    public function test_write_committed_while_cache_remains_disabled_leaves_versions_unchanged(): void
    {
        $author = Author::query()->create(['name' => 'Before']);
        $read = static fn(): string => Author::findOrFail($author->getKey())->name;
        $writer = DB::connection();
        $versionKey = $this->versionKey($writer);
        $this->assertWarmValue($writer, $read, 'Before');
        $before = (int) $this->cacheStore()->getRaw($versionKey);

        try {
            $this->assertTrue($this->cacheManager()->disableCache());
            $writer->beginTransaction();
            $author->newQuery()->whereKey($author->getKey())->update(['name' => 'After']);
            $writer->commit();

            $this->assertSame($before, (int) $this->cacheStore()->getRaw($versionKey));
            $this->assertNotNull($this->cacheManager()->enableCache());
            $this->assertWarmValue($writer, $read, 'After');
        } finally {
            if ($writer->transactionLevel() > 0) {
                $writer->rollBack();
            }
        }
    }

    public function test_enabled_write_commits_without_refreshing_runtime_state(): void
    {
        $author = Author::query()->create(['name' => 'Before']);
        $writer = DB::connection();
        $versionKey = $this->versionKey($writer);
        $before = (int) $this->cacheStore()->getRaw($versionKey);
        $redis = Redis::connection('normcache-test');
        $redis->setEventDispatcher($this->app->make('events'));
        $reads = 0;
        $redis->listen(static function (CommandExecuted $event) use (&$reads): void {
            if (strtolower($event->command) === 'mget') {
                $reads++;
            }
        });

        try {
            $writer->beginTransaction();
            $author->newQuery()->whereKey($author->getKey())->update(['name' => 'After']);
            $reads = 0;
            $writer->commit();

            $this->assertSame(0, $reads, 'A normal commit must not fetch the runtime switch.');
            $this->assertSame($before + 1, (int) $this->cacheStore()->getRaw($versionKey));
        } finally {
            if ($writer->transactionLevel() > 0) {
                $writer->rollBack();
            }
            $redis->unsetEventDispatcher();
        }
    }

    public function test_same_table_targets_keep_distinct_transaction_dispositions(): void
    {
        $author = Author::query()->create(['name' => 'Before']);
        $writer = $this->sharedConnection();
        $reader = DB::connection();
        $alias = (new Author)->setConnection($writer->getName());
        $versionKey = $this->versionKey($reader);
        $read = static fn(): string => Author::findOrFail($author->getKey())->name;
        $before = (int) $this->cacheStore()->getRaw($versionKey);

        try {
            // Two immediate aliases have one physical invalidation effect.
            $this->assertTrue($this->cacheManager()->invalidate([$alias, $author]));
            $this->assertSame($before + 1, (int) $this->cacheStore()->getRaw($versionKey));

            $writer->beginTransaction();
            $writer->table('authors')->where('id', $author->getKey())->update(['name' => 'After']);
            $this->assertTrue($this->cacheManager()->invalidate([$alias, $author]));
            $this->assertSame($before + 2, (int) $this->cacheStore()->getRaw($versionKey));
            $this->assertWarmValue($reader, $read, 'Before');

            $writer->commit();
            $this->assertSame($before + 3, (int) $this->cacheStore()->getRaw($versionKey));
            $this->assertWarmValue($reader, $read, 'After');
        } finally {
            if ($writer->transactionLevel() > 0) {
                $writer->rollBack();
            }
            DB::purge($writer->getName());
        }
    }

    private function sharedConnection(): Connection
    {
        $name = 'invalidation_peer';
        $connection = DB::connection();
        config()->set("database.connections.{$name}", array_replace($connection->getConfig(), [
            'name' => $name,
            'normcache_scope' => $connection->getName(),
        ]));

        return DB::connection($name);
    }

    private function versionKey(Connection $connection): string
    {
        $table = app(TableIdentityResolver::class)->resolve($connection, 'authors');
        $this->assertNotNull($table);

        return $this->cacheKeys()->version($table);
    }

    private function assertWarmValue(Connection $connection, callable $read, string $expected): void
    {
        $this->assertSame($expected, $read());
        $connection->flushQueryLog();
        $connection->enableQueryLog();

        try {
            $this->assertSame($expected, $read());
            $this->assertSame([], $connection->getQueryLog());
        } finally {
            $connection->disableQueryLog();
        }
    }
}
