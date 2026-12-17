<?php

namespace NormCache\Tests\Unit;

use Illuminate\Database\Connection;
use Illuminate\Database\MariaDbConnection;
use Illuminate\Database\MySqlConnection;
use Illuminate\Database\PostgresConnection;
use Illuminate\Database\SQLiteConnection;
use Illuminate\Database\SqlServerConnection;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\UnitTestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class TableIdentityResolverTest extends UnitTestCase
{
    public function test_postgres_uses_configured_schema_without_schema_introspection(): void
    {
        $connection = $this->connection('pgsql', ['schema' => 'tenant']);

        $identity = app(TableIdentityResolver::class)->resolve($connection, 'posts');

        $this->assertSame('tenant', $identity?->schema);
    }

    public function test_qualified_postgres_table_supplies_its_schema(): void
    {
        $identity = app(TableIdentityResolver::class)->resolve(
            $this->connection('pgsql', ['schema' => 'public']),
            'tenant.posts as p',
        );

        $this->assertSame('tenant', $identity?->schema);
        $this->assertSame('posts', $identity?->table);
    }

    #[DataProvider('ambiguousSearchPaths')]
    public function test_ambiguous_postgres_search_paths_require_a_qualified_source(string|array $path): void
    {
        $connection = $this->connection('pgsql', ['search_path' => $path, 'username' => 'reader']);
        $resolver = app(TableIdentityResolver::class);

        $this->assertNull($resolver->resolve($connection, 'posts'));
        $this->assertSame('public', $resolver->resolve($connection, 'public.posts')?->schema);
    }

    public static function ambiguousSearchPaths(): array
    {
        return [
            'multiple schemas' => ['reporting, public'],
            'schema array' => [['reporting', 'public']],
            'user schema first' => ['"$user", public'],
            'user with configured username' => [['$user']],
            'empty schema array' => [[]],
            'user schema only' => ['$user'],
            'empty search path' => [''],
        ];
    }

    public function test_qualified_tables_share_invalidation_across_search_paths_on_the_same_source(): void
    {
        $resolver = app(TableIdentityResolver::class);
        $tenant = $this->connection('pgsql', ['search_path' => 'tenant']);
        $reporting = $this->connection('pgsql', ['search_path' => 'reporting']);
        $posts = $resolver->resolve($tenant, 'posts');

        $this->assertNotNull($posts);
        $this->assertSame($posts->hash, $resolver->resolve($reporting, 'tenant.posts')?->hash);
        $this->assertNotSame($posts->hash, $resolver->resolve($reporting, 'posts')?->hash);
    }

    public function test_search_path_changes_retire_identities_even_with_an_explicit_source_scope(): void
    {
        $config = [
            'driver' => 'pgsql',
            'name' => 'testing',
            'normcache_scope' => 'shared',
            'search_path' => 'tenant',
        ];
        $connection = new PostgresConnection(new \PDO('sqlite::memory:'), 'app', '', $config);
        $resolver = app(TableIdentityResolver::class);

        $this->assertSame('tenant', $resolver->resolve($connection, 'posts')?->schema);

        (new \ReflectionProperty(Connection::class, 'config'))->setValue(
            $connection,
            [...$config, 'search_path' => 'tenant, public'],
        );

        $this->assertNull($resolver->resolve($connection, 'posts'));
    }

    public function test_unqualified_sources_are_resolved_without_checking_table_existence(): void
    {
        $connection = $this->connection('pgsql', ['schema' => 'public']);

        $identity = app(TableIdentityResolver::class)->resolve($connection, 'not_migrated_yet');

        $this->assertSame('not_migrated_yet', $identity?->table);
    }

    public function test_sqlite_temporary_and_memory_databases_bypass_shared_storage(): void
    {
        $resolver = app(TableIdentityResolver::class);
        $connection = $this->sqliteConnection('temporary');

        foreach (['', ':memory:', 'file:posts?mode=memory', 'file:posts?cache=shared&mode=memory'] as $database) {
            $connection->setDatabaseName($database);
            $this->assertNull($resolver->resolve($connection, 'posts'));
        }
    }

    public function test_sqlite_case_and_main_schema_variants_share_one_identity(): void
    {
        $resolver = app(TableIdentityResolver::class);
        $connection = $this->sqliteConnection('case-identity');

        $lower = $resolver->resolve($connection, 'posts');
        $upper = $resolver->resolve($connection, 'POSTS');
        $qualified = $resolver->resolve($connection, 'MAIN.Posts');

        $this->assertNotNull($lower);
        $this->assertSame('main', $lower->schema);
        $this->assertSame('posts', $lower->table);
        $this->assertSame($lower->hash, $upper?->hash);
        $this->assertSame($lower->hash, $qualified?->hash);
    }

    public function test_source_scope_defaults_to_connection_name_and_rejects_invalid_scopes(): void
    {
        $resolver = app(TableIdentityResolver::class);

        $default = $resolver->resolve($this->connection('pgsql', ['search_path' => 'tenant']), 'posts');
        $overridden = $resolver->resolve(
            $this->connection('pgsql', ['normcache_scope' => 'shared-source', 'search_path' => 'tenant']),
            'posts',
        );
        $invalid = $resolver->resolve($this->connection('pgsql', ['normcache_scope' => [], 'schema' => 'public']), 'posts');
        $empty = $resolver->resolve($this->connection('pgsql', ['normcache_scope' => '', 'schema' => 'public']), 'posts');
        $unnamed = $resolver->resolve(
            new PostgresConnection(
                static fn() => throw new \LogicException('Resolving a table must not open a database connection.'),
                'app',
                '',
                ['driver' => 'pgsql', 'schema' => 'public'],
            ),
            'posts',
        );

        $this->assertSame('testing', $default?->sourceScope);
        $this->assertSame('shared-source', $overridden?->sourceScope);
        $this->assertNull($invalid);
        $this->assertNull($empty);
        $this->assertNull($unnamed);
    }

    public function test_source_scope_changes_retire_memoized_identities(): void
    {
        $resolver = app(TableIdentityResolver::class);
        $connection = $this->sqliteConnection('source-scope');
        $config = (array) (new \ReflectionProperty(Connection::class, 'config'))->getValue($connection);
        $property = new \ReflectionProperty(Connection::class, 'config');

        $property->setValue($connection, [...$config, 'normcache_scope' => 'tenant-a']);
        $first = $resolver->resolve($connection, 'posts');

        $property->setValue($connection, [...$config, 'normcache_scope' => 'tenant-b']);
        $second = $resolver->resolve($connection, 'posts');

        $this->assertSame('tenant-a', $first?->sourceScope);
        $this->assertSame('tenant-b', $second?->sourceScope);
        $this->assertNotSame($first?->hash, $second?->hash);
    }

    public function test_quoted_identifiers_with_spaces_bypass_table_identity_resolution(): void
    {
        $identity = app(TableIdentityResolver::class)->resolve(
            $this->connection('sqlsrv', ['schema' => 'dbo']),
            '[Order Details]',
        );

        $this->assertNull($identity);
    }

    public function test_mysql_database_qualification_and_aliases_share_the_same_identity(): void
    {
        $resolver = app(TableIdentityResolver::class);
        $connection = $this->connection('mysql', []);
        $posts = $resolver->resolve($connection, 'posts');

        $this->assertNotNull($posts);
        $this->assertSame('app.posts', $posts->qualifiedTable());
        $this->assertSame($posts->hash, $resolver->resolve($connection, 'app.posts as p')?->hash);
        $this->assertNotSame($posts->hash, $resolver->resolve($connection, 'tenant.posts')?->hash);
    }

    public function test_sql_server_resolves_schemas_without_opening_a_connection(): void
    {
        $resolver = app(TableIdentityResolver::class);
        $connection = $this->connection('sqlsrv', ['schema' => 'tenant', 'search_path' => 'public']);

        $this->assertSame('tenant.posts', $resolver->resolve($connection, 'posts')?->qualifiedTable());
        $this->assertSame('dbo.posts', $resolver->resolve($connection, 'dbo.posts')?->qualifiedTable());
        $this->assertNull($resolver->resolve($connection, 'other.dbo.posts'));
    }

    #[DataProvider('mysqlConnections')]
    public function test_mysql_cross_database_references_use_the_target_database_identity(string $driver): void
    {
        $resolver = app(TableIdentityResolver::class);
        $connection = $this->connection($driver, []);
        $qualified = $resolver->resolve($connection, 'tenant.posts');
        $connection->setDatabaseName('tenant');

        $this->assertNotNull($qualified);
        $this->assertSame($qualified->hash, $resolver->resolve($connection, 'posts')?->hash);
    }

    public static function mysqlConnections(): array
    {
        return [['mysql'], ['mariadb']];
    }

    public function test_sql_server_default_schema_is_resolved_offline(): void
    {
        $identity = app(TableIdentityResolver::class)->resolve($this->connection('sqlsrv', []), 'posts');

        $this->assertSame('dbo.posts', $identity?->qualifiedTable());
    }

    public function test_four_part_sql_server_sources_bypass_table_identity_resolution(): void
    {
        $identity = app(TableIdentityResolver::class)->resolve(
            $this->connection('sqlsrv', ['schema' => 'dbo']),
            'server.database.schema.posts',
        );

        $this->assertNull($identity);
    }

    public function test_aliases_reuse_one_memoized_identity_without_retaining_the_alias(): void
    {
        $connection = $this->connection('pgsql', ['schema' => 'public']);
        $resolver = app(TableIdentityResolver::class);
        $base = $resolver->resolve($connection, 'posts');

        for ($index = 0; $index < 300; $index++) {
            $alias = "post_{$index}";
            $aliased = $resolver->resolve($connection, "posts as {$alias}");
            $this->assertSame($alias, $aliased?->alias);
            $this->assertSame($base?->hash, $aliased?->hash);
        }

        $connections = (new \ReflectionProperty($resolver, 'connections'))->getValue($resolver);
        $this->assertSame(['posts' => $base], $connections[$connection]['identities']);
        $this->assertNull($base?->alias);
    }

    public function test_the_per_connection_memo_is_bounded_for_distinct_table_names(): void
    {
        $connection = $this->connection('pgsql', ['schema' => 'public']);
        $resolver = app(TableIdentityResolver::class);
        $first = $resolver->resolve($connection, 'posts');

        for ($index = 0; $index < 300; $index++) {
            $resolver->resolve($connection, "posts_{$index}");
        }

        $connections = (new \ReflectionProperty($resolver, 'connections'))->getValue($resolver);
        $this->assertCount(256, $connections[$connection]['identities']);
        $this->assertSame($first, $resolver->resolve($connection, 'posts'));
        $this->assertSame('public.posts_299', $resolver->resolve($connection, 'posts_299')?->qualifiedTable());
    }

    #[DataProvider('mysqlCaseModes')]
    public function test_mysql_uses_the_actual_case_mode_and_keeps_sql_spelling(
        string $driver,
        int|string $mode,
        bool $folds,
    ): void {
        $connection = $this->connection($driver, [], $this->mysqlCasePdo($mode));
        $resolver = app(TableIdentityResolver::class);
        $canonical = $resolver->resolve($connection, 'app.posts');
        $mixed = $resolver->resolve($connection, 'App.Posts as p');

        $this->assertSame('App.Posts', $mixed?->qualifiedTable());
        $this->assertSame('p', $mixed?->alias);
        $this->assertSame($folds, $canonical?->hash === $mixed?->hash);

        $connection->setDatabaseName('App');
        $this->assertSame($folds, $canonical?->hash === $resolver->resolve($connection, 'posts')?->hash);

        $connection->setTablePrefix('ReView_');
        $actual = $resolver->resolve($connection, 'Posts');
        $connection->setTablePrefix('');
        $expected = $resolver->resolve($connection, 'app.review_posts');

        $this->assertSame('ReView_', $actual?->prefix);
        $this->assertSame('App.Posts', $actual?->qualifiedTable());
        $this->assertSame($folds, $expected?->hash === $actual?->hash);
    }

    public static function mysqlCaseModes(): array
    {
        return [
            'case sensitive' => ['mysql', 0, false],
            'folds on disk' => ['mysql', '1', true],
            'folds on lookup' => ['mysql', 2, true],
            'MariaDB' => ['mariadb', '1', true],
        ];
    }

    public function test_mysql_does_not_reuse_a_case_mode_after_switching_pdo(): void
    {
        $connection = $this->connection('mysql', [], $this->mysqlCasePdo(0));
        $resolver = app(TableIdentityResolver::class);
        $lower = $resolver->resolve($connection, 'posts');
        $this->assertNotSame($lower?->hash, $resolver->resolve($connection, 'POSTS')?->hash);

        $connection->setPdo($this->mysqlCasePdo(2));
        $this->assertSame($lower?->hash, $resolver->resolve($connection, 'POSTS')?->hash);
    }

    public function test_mysql_bypasses_mixed_case_when_the_case_mode_is_unverified(): void
    {
        $connection = $this->connection('mysql', [], $this->mysqlCasePdo(false));
        $resolver = app(TableIdentityResolver::class);

        $this->assertNotNull($resolver->resolve($connection, 'posts'));
        $this->assertNull($resolver->resolve($connection, 'Posts'));
    }

    private function mysqlCasePdo(int|string|false $mode): \PDO
    {
        $statement = $this->createMock(\PDOStatement::class);
        $statement->expects($this->once())->method('fetchColumn')->willReturn($mode);
        $pdo = $this->createMock(\PDO::class);
        $pdo->expects($this->once())->method('query')->with('select @@lower_case_table_names')->willReturn($statement);

        return $pdo;
    }

    public function test_sqlite_does_not_share_temp_or_memory_attachment_identities(): void
    {
        $connection = $this->sqliteConnection('attached-memory');
        $resolver = app(TableIdentityResolver::class);
        $connection->getPdo()->exec("attach database ':memory:' as volatile");

        $this->assertNotNull($resolver->resolve($connection, 'main.posts'));
        $this->assertNull($resolver->resolve($connection, 'temp.posts'));
        $this->assertNull($resolver->resolve($connection, 'volatile.posts'));
        $this->assertNull($resolver->resolve($connection, 'unattached.posts'));
    }

    public function test_metadata_is_released_when_its_connection_is_discarded(): void
    {
        $resolver = app(TableIdentityResolver::class);
        $connection = $this->sqliteConnection('weak-map');

        $resolver->resolve($connection, 'posts');
        $this->assertSame(1, $this->cachedConnectionCount($resolver));

        unset($connection);
        gc_collect_cycles();

        $this->assertSame(0, $this->cachedConnectionCount($resolver));
    }

    private function cachedConnectionCount(TableIdentityResolver $resolver): int
    {
        $connections = (new \ReflectionProperty($resolver, 'connections'))->getValue($resolver);

        return count($connections);
    }

    private function sqliteConnection(string $tenant): Connection
    {
        $path = sys_get_temp_dir() . '/normcache-' . $tenant . '.sqlite';
        touch($path);

        return new SQLiteConnection(
            new \PDO('sqlite:' . $path),
            $path,
            '',
            ['name' => 'tenant', 'driver' => 'sqlite'],
        );
    }

    /** @param array<string, mixed> $config */
    private function connection(string $driver, array $config, ?\PDO $pdo = null): Connection
    {
        $class = match ($driver) {
            'mysql' => MySqlConnection::class,
            'mariadb' => MariaDbConnection::class,
            'pgsql' => PostgresConnection::class,
            'sqlsrv' => SqlServerConnection::class,
        };

        return new $class(
            $pdo ?? static fn() => throw new \LogicException('Resolving a table must not open a database connection.'),
            'app',
            '',
            ['name' => 'testing', 'driver' => $driver, ...$config],
        );
    }
}
