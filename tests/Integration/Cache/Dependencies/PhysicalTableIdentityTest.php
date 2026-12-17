<?php

namespace NormCache\Tests\Integration\Cache\Dependencies;

use Illuminate\Support\Facades\DB;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\TestCase;

final class PhysicalTableIdentityTest extends TestCase
{
    public function test_unqualified_sqlite_sources_follow_the_current_attachment(): void
    {
        if (DB::connection()->getDriverName() !== 'sqlite') {
            $this->markTestSkipped('Requires SQLite attachments.');
        }

        $model = (new Author)->setTable('tenant_authors');
        foreach (['First', 'Second'] as $name) {
            DB::statement("attach database ':memory:' as tenant");
            try {
                DB::statement('create table tenant.tenant_authors (id integer primary key, name text)');
                DB::table('tenant.tenant_authors')->insert(['id' => 1, 'name' => $name]);
                $this->assertSame($name, $model->newQuery()->findOrFail(1)->name);
                $this->assertSame([$name], $model->newQuery()->get()->pluck('name')->all());
            } finally {
                DB::statement('detach database tenant');
            }
        }
    }

    public function test_reopening_a_private_sqlite_database_cannot_reuse_rows_from_the_previous_connection(): void
    {
        config(['database.connections.isolated' => [
            'driver' => 'sqlite',
            'database' => 'file:authors?mode=memory&cache=private',
        ]]);

        try {
            foreach (['First', 'Second'] as $name) {
                DB::purge('isolated');
                DB::connection('isolated')->statement('create table authors (id integer primary key, name text)');
                Author::on('isolated')->insert(['id' => 1, 'name' => $name]);

                $this->assertSame($name, Author::on('isolated')->findOrFail(1)->name);
            }
        } finally {
            DB::purge('isolated');
        }
    }

    public function test_sqlite_reattachment_never_reuses_the_previous_files_rows_or_membership(): void
    {
        $connection = DB::connection();
        if ($connection->getDriverName() !== 'sqlite') {
            $this->markTestSkipped('SQLite attachments are scoped to a connection.');
        }

        $files = $hashes = [];
        $schema = null;
        $resolver = app(TableIdentityResolver::class);
        $attach = function (string $file, string $alias) use ($connection, &$schema): void {
            if ($schema !== null) {
                $connection->statement('detach database ' . $schema);
                $schema = null;
            }

            $connection->statement('attach database ? as ' . $alias, [$file]);
            $schema = $alias;
        };
        $author = static fn() => (new Author)->setTable('tenant.authors');

        try {
            foreach (['First', 'Second'] as $name) {
                $files[$name] = tempnam(sys_get_temp_dir(), 'normcache-attach-');
                $this->assertIsString($files[$name]);
                $attach($files[$name], 'tenant');
                $connection->statement('create table tenant.authors (id integer primary key, name text)');
                $connection->insert('insert into tenant.authors (id, name) values (?, ?)', [1, $name]);

                $identity = $resolver->resolve($connection, 'tenant.authors');
                $this->assertSame(realpath($files[$name]), $identity?->database);
                $hashes[$name] = $identity?->hash;
                $model = $author();
                $this->assertSame($name, $model->newQuery()->where('id', 1)->firstOrFail()->name);
                $this->assertSame([$name], $model->newQuery()->orderBy('id')->get()->pluck('name')->all());
                $this->assertWarmCacheHit(fn() => $model->newQuery()->orderBy('id')->get());
            }

            $this->assertNotSame($hashes['First'], $hashes['Second']);
            $attach($files['First'], 'renamed');
            $this->assertSame($hashes['First'], $resolver->resolve($connection, 'renamed.authors')?->hash);
            $renamed = (new Author)->setTable('renamed.authors');
            $this->assertWarmCacheHit(fn() => $renamed->newQuery()->where('id', 1)->firstOrFail());
            $this->assertSame('First', $renamed->newQuery()->where('id', 1)->firstOrFail()->name);

            $renamed->newQuery()->toBase()->where('id', 1)->update(['name' => 'Changed']);
            $attach($files['First'], 'tenant');
            $this->assertSame('Changed', $author()->newQuery()->where('id', 1)->firstOrFail()->name);
        } finally {
            if ($schema !== null) {
                $connection->statement('detach database ' . $schema);
            }
            foreach ($files as $file) {
                if (is_string($file)) {
                    unlink($file);
                }
            }
        }
    }

    public function test_mysql_alias_case_follows_the_live_server_mode(): void
    {
        $connection = DB::connection();
        if (!in_array($connection->getDriverName(), ['mysql', 'mariadb'], true)) {
            $this->markTestSkipped('Requires MySQL or MariaDB table-name case handling.');
        }

        $lowerTable = 'review_case_authors';
        $upperTable = strtoupper($lowerTable);
        $caseSensitive = (int) $connection->scalar('select @@lower_case_table_names') === 0;
        $connection->statement('create table ' . $lowerTable . ' (id bigint primary key, name varchar(100))');
        $lower = (new Author)->setTable($lowerTable);
        $upper = (new Author)->setTable($upperTable);

        try {
            $connection->insert('insert into ' . $lowerTable . ' (id, name) values (?, ?)', [1, 'Lower']);
            if ($caseSensitive) {
                $connection->statement('create table ' . $upperTable . ' (id bigint primary key, name varchar(100))');
                $connection->insert('insert into ' . $upperTable . ' (id, name) values (?, ?)', [1, 'Upper']);
            }

            $this->assertSame('Lower', $lower->newQuery()->findOrFail(1)->name);
            $this->assertSame($caseSensitive ? 'Upper' : 'Lower', $upper->newQuery()->findOrFail(1)->name);
            $upper->newQuery()->toBase()->where('id', 1)->update(['name' => 'Changed']);
            $this->assertSame($caseSensitive ? 'Lower' : 'Changed', $lower->newQuery()->findOrFail(1)->name);
            $this->assertSame('Changed', $upper->newQuery()->findOrFail(1)->name);
            $this->assertWarmCacheHit(fn() => $lower->newQuery()->findOrFail(1));
            $this->assertWarmCacheHit(fn() => $upper->newQuery()->findOrFail(1));
        } finally {
            if ($caseSensitive) {
                $connection->statement('drop table if exists ' . $upperTable);
            }
            $connection->statement('drop table ' . $lowerTable);
        }
    }

    public function test_aliases_share_rows_and_invalidation_across_prefix_spellings(): void
    {
        $base = config('database.connections.testing');
        config([
            'database.connections.review_prefixed' => array_replace($base, [
                'prefix' => 'review_',
                'normcache_scope' => 'same-physical-database',
            ]),
            'database.connections.review_plain' => array_replace($base, [
                'prefix' => '',
                'normcache_scope' => 'same-physical-database',
            ]),
        ]);
        DB::connection('review_plain')->statement('create table review_authors (id integer primary key, name varchar(100))');
        $prefixed = (new Author)->setConnection('review_prefixed');
        $plain = (new Author)->setConnection('review_plain')->setTable('review_authors');

        try {
            $plain->newQuery()->toBase()->insert(['id' => 1, 'name' => 'Before']);
            $this->assertSame('Before', $prefixed->newQuery()->find(1)->name);
            $plain->newQuery()->toBase()->where('id', 1)->update(['name' => 'After']);
            $this->assertSame('After', $prefixed->newQuery()->find(1)->name);
            $this->assertWarmCacheHit(fn() => $plain->newQuery()->find(1));

            $prefixed->newQuery()->toBase()->where('id', 1)->update(['name' => 'Final']);
            $this->assertSame('Final', $plain->newQuery()->find(1)->name);
            $this->assertWarmCacheHit(fn() => $prefixed->newQuery()->find(1));
            $this->deleteCacheKeys($this->cacheKeysMatching(':r:g'));
            $this->assertSame('Final', $prefixed->newQuery()->orderBy('id')->first()->name);
        } finally {
            DB::connection('review_plain')->statement('drop table review_authors');
        }
    }
}
