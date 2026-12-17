<?php

namespace NormCache\Tests\Integration\Cache\Invalidation;

use Illuminate\Database\Eloquent\Model;
use Illuminate\Database\Query\Grammars\SQLiteGrammar;
use Illuminate\Database\Query\Processors\SQLiteProcessor;
use Illuminate\Database\SQLiteConnection;
use Illuminate\Support\Facades\DB;
use NormCache\Cache\PendingInvalidations;
use NormCache\Facades\NormCache;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Traits\Cacheable;
use PHPUnit\Framework\Attributes\DataProvider;

final class PublicConnectionAwareInvalidationModel extends Model
{
    use Cacheable;

    protected $connection = 'manual_reporting_alias';

    public $timestamps = false;

    protected $guarded = [];

    public function getTable(): string
    {
        return $this->getConnectionName() === 'manual_primary_alias'
            ? 'primary_users'
            : 'reporting_users';
    }
}

final class PublicInvalidationTest extends TestCase
{
    private int $postId;

    protected function setUp(): void
    {
        parent::setUp();

        $author = Author::query()->create(['name' => 'Author']);
        $this->postId = (int) RawPost::query()->toBase()->insertGetId([
            'title' => 'Public',
            'views' => 1,
            'published' => true,
            'author_id' => $author->getKey(),
            'created_at' => now(),
            'updated_at' => now(),
        ]);
    }

    public function test_flush_all_is_one_epoch_increment_and_invalidates_every_payload(): void
    {
        $read = fn() => RawPost::query()->toBase()->where('id', $this->postId)->first();
        $read();
        $read();

        $before = (int) ($this->cacheStore()->getRaw(
            $this->cacheKeys()->epoch(),
        ) ?? '0');

        $this->assertTrue(NormCache::flushAll());
        $this->assertSame(
            $before + 1,
            (int) $this->cacheStore()->getRaw($this->cacheKeys()->epoch()),
        );

        DB::flushQueryLog();
        DB::enableQueryLog();
        $read();
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_flush_tag_invalidates_only_that_query_namespace(): void
    {
        $tagged = fn() => RawPost::query()->toBase()->where('id', $this->postId)->tag('homepage')->get();
        $untagged = fn() => RawPost::query()->toBase()->where('id', $this->postId)->get();

        $tagged();
        $untagged();
        $tagged();
        $untagged();

        $this->assertTrue(NormCache::flushTag('homepage'));

        DB::flushQueryLog();
        DB::enableQueryLog();
        $tagged();
        $untagged();
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_table_invalidation_is_broad_and_boolean(): void
    {
        RawPost::query()->toBase()->get();
        $this->assertTrue(NormCache::invalidate('posts', 'testing'));

        DB::flushQueryLog();
        DB::enableQueryLog();
        RawPost::query()->toBase()->get();
        DB::disableQueryLog();

        $this->assertCount(2, DB::getQueryLog());
    }

    /**
     * @return array<string, array{0: callable(): (Model|string|list<Model|string>)}>
     */
    public static function invalidationTargets(): array
    {
        return [
            'table name' => [fn() => 'posts'],
            'model class' => [fn() => Post::class],
            'model instance' => [fn() => new Post],
            'hydrated model' => [fn() => Post::query()->firstOrFail()],
            'same table via three targets' => [fn() => ['posts', Post::class, new Post]],
        ];
    }

    #[DataProvider('invalidationTargets')]
    public function test_invalidate_advances_each_table_once(callable $target): void
    {
        Post::query()->get();
        $identity = app(TableIdentityResolver::class)
            ->resolve(DB::connection(), 'posts');
        $this->assertNotNull($identity);
        $versionKey = $this->cacheKeys()->version($identity);
        $generationKey = $this->cacheKeys()->generation($identity);
        $version = (int) ($this->cacheStore()->getRaw($versionKey) ?? '0');
        $generation = (int) ($this->cacheStore()->getRaw($generationKey) ?? '0');

        $this->assertTrue(NormCache::invalidate($target()));
        $this->assertSame($version + 1, (int) $this->cacheStore()->getRaw($versionKey));
        $this->assertSame($generation + 1, (int) $this->cacheStore()->getRaw($generationKey));

        DB::flushQueryLog();
        DB::enableQueryLog();
        Post::query()->get();
        DB::disableQueryLog();

        $this->assertCount(2, DB::getQueryLog());
    }

    public function test_model_invalidation_applies_the_connection_before_resolving_the_table(): void
    {
        $database = tempnam(sys_get_temp_dir(), 'normcache-manual-invalidation-');
        $this->assertIsString($database);

        $connectionName = 'manual_primary_alias';
        $this->configureSqliteConnection($connectionName, $database, $connectionName);

        try {
            $connection = DB::connection($connectionName);
            $pdo = $connection->getPdo();
            $pdo->exec('create table primary_users (id integer primary key, name text not null)');
            $pdo->exec('create table reporting_users (id integer primary key, name text not null)');
            $pdo->exec("insert into primary_users (id, name) values (1, 'Before')");

            $readPrimary = static fn() => PublicConnectionAwareInvalidationModel::on($connectionName)
                ->toBase()
                ->where('id', 1)
                ->first()?->name;
            $assertWarm = function (string $expected) use ($connection, $readPrimary): void {
                $connection->flushQueryLog();
                $connection->enableQueryLog();
                try {
                    $this->assertSame($expected, $readPrimary());
                    $this->assertSame([], $connection->getQueryLog());
                } finally {
                    $connection->disableQueryLog();
                }
            };

            $this->assertSame('Before', $readPrimary());
            $pdo->exec("update primary_users set name = 'After class' where id = 1");
            $assertWarm('Before');

            $this->assertTrue(NormCache::invalidate(
                PublicConnectionAwareInvalidationModel::class,
                $connectionName,
            ));
            $this->assertSame('After class', $readPrimary());

            $pdo->exec("update primary_users set name = 'After instance' where id = 1");
            $assertWarm('After class');
            $model = new PublicConnectionAwareInvalidationModel;

            $this->assertSame('manual_reporting_alias', $model->getConnectionName());
            $this->assertTrue(NormCache::invalidate($model, $connectionName));
            $this->assertSame('manual_reporting_alias', $model->getConnectionName());
            $this->assertSame('After instance', $readPrimary());
        } finally {
            DB::disconnect($connectionName);
            DB::purge($connectionName);

            if (is_file($database)) {
                unlink($database);
            }
        }
    }

    private function configureSqliteConnection(
        string $name,
        string $database,
        string $scope,
    ): void {
        config()->set("database.connections.{$name}", [
            'driver' => 'sqlite',
            'database' => $database,
            'prefix' => '',
            'normcache_scope' => $scope,
        ]);
        DB::purge($name);
    }

    public function test_precise_ids_are_merged_at_commit_and_discarded_on_rollback(): void
    {
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'posts');
        $version = $this->cacheKeys()->version($table);
        $before = (int) $this->cacheStore()->getRaw($version);
        $model = Post::findOrFail($this->postId);
        DB::beginTransaction();
        NormCache::invalidateRows($model, [$this->postId]);
        DB::rollBack();
        $this->assertSame($before, (int) $this->cacheStore()->getRaw($version));
        DB::transaction(function () use ($model, $version, $before): void {
            DB::table('posts')->where('id', $this->postId)->update(['title' => 'New']);
            NormCache::invalidateRows($model, [$this->postId]);
            NormCache::invalidateRows(Post::class, [42], connection: 'testing');
            $this->assertSame($before, (int) $this->cacheStore()->getRaw($version));
        });

        $this->assertSame($before + 1, (int) $this->cacheStore()->getRaw($version));
        $this->assertSame('New', Post::findOrFail($this->postId)->title);
    }

    public function test_ambiguous_and_oversized_sets_invalidate_the_generation(): void
    {
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'posts');
        $generation = $this->cacheKeys()->generation($table);
        $before = (int) $this->cacheStore()->getRaw($generation);
        $this->assertTrue(NormCache::invalidateRows(Post::class, []));
        $this->assertSame($before, (int) $this->cacheStore()->getRaw($generation));
        NormCache::invalidateRows(Post::class, ['01']);
        NormCache::invalidateRows(Post::class, range(1, 1001));
        $this->assertSame($before + 2, (int) $this->cacheStore()->getRaw($generation));
    }

    public function test_invalidate_rows_rejects_non_model_class_names(): void
    {
        $this->expectException(\InvalidArgumentException::class);

        NormCache::invalidateRows('posts', [1]);
    }

    public function test_runtime_disabled_manual_invalidation_returns_true_without_bumping_versions(): void
    {
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'posts');
        $version = $this->cacheKeys()->version($table);
        $before = (int) ($this->cacheStore()->getRaw($version) ?? '0');

        $this->assertTrue(NormCache::disableCache());
        $this->assertTrue(NormCache::invalidate(Post::class));
        $this->assertTrue(NormCache::invalidateRows(Post::class, [$this->postId]));
        $this->assertSame($before, (int) ($this->cacheStore()->getRaw($version) ?? '0'));
    }

    public function test_unnamed_connection_can_invalidate_after_its_transaction_finishes(): void
    {
        if (DB::connection()->getDriverName() !== 'sqlite') {
            $this->markTestSkipped('Uses a standalone unnamed SQLite connection.');
        }

        $database = tempnam(sys_get_temp_dir(), 'normcache-unnamed-');
        $this->assertIsString($database);
        $pdo = new \PDO('sqlite:' . $database);
        $pdo->exec('create table posts (id integer primary key, title text not null)');
        $pdo->exec("insert into posts (id, title) values (1, 'Before')");
        $unnamed = new SQLiteConnection($pdo, $database, '', [
            'driver' => 'sqlite',
            'database' => $database,
            'prefix' => '',
            'normcache_scope' => 'unnamed-manual-scope',
        ]);
        $unnamed->setQueryGrammar(new SQLiteGrammar($unnamed));
        $unnamed->setPostProcessor(new SQLiteProcessor);

        $model = new class extends Model
        {
            protected $table = 'posts';

            public ?SQLiteConnection $unnamedConnection = null;

            public function getConnection()
            {
                return $this->unnamedConnection ?? parent::getConnection();
            }
        };
        $model->unnamedConnection = $unnamed;

        $table = app(TableIdentityResolver::class)->resolve($unnamed, 'posts');
        $this->assertNotNull($table);
        $versionKey = $this->cacheKeys()->version($table);
        $before = (int) ($this->cacheStore()->getRaw($versionKey) ?? '0');

        try {
            // Default connection is in a transaction, but the unnamed connection is not: must invalidate immediately.
            DB::beginTransaction();
            $this->assertTrue(NormCache::invalidate($model));
            $this->assertSame($before + 1, (int) $this->cacheStore()->getRaw($versionKey));
            DB::rollBack();

            $pending = app(PendingInvalidations::class);
            $unnamed->beginTransaction();
            $unnamed->table('posts')->where('id', 1)->update(['title' => 'Rolled back']);
            $this->assertFalse(NormCache::invalidateRows($model, [1]));
            $unnamed->rollBack();
            $this->assertSame('Before', $unnamed->table('posts')->where('id', 1)->value('title'));
            $this->assertSame([], $pending->connections);
            $this->assertSame($before + 1, (int) $this->cacheStore()->getRaw($versionKey));

            $unnamed->beginTransaction();
            $unnamed->table('posts')->where('id', 1)->update(['title' => 'Committed']);
            $this->assertFalse(NormCache::invalidate($model));
            $unnamed->commit();
            $this->assertSame('Committed', $unnamed->table('posts')->where('id', 1)->value('title'));
            $this->assertSame([], $pending->connections);
            $this->assertSame($before + 1, (int) $this->cacheStore()->getRaw($versionKey));

            $this->assertTrue(NormCache::invalidateRows($model, [1]));
            $this->assertSame($before + 2, (int) $this->cacheStore()->getRaw($versionKey));
        } finally {
            if (DB::connection()->transactionLevel() > 0) {
                DB::rollBack();
            }
            if ($unnamed->transactionLevel() > 0) {
                $unnamed->rollBack();
            }
            if (is_file($database)) {
                unlink($database);
            }
        }
    }
}
