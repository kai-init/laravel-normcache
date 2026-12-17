<?php

namespace NormCache\Tests\Unit;

use NormCache\Support\QueryIdentity;
use NormCache\Tests\UnitTestCase;

final class QueryIdentityTest extends UnitTestCase
{
    public function test_identity_is_typed_ordered_and_full_width(): void
    {
        $identity = new QueryIdentity;

        $integer = $identity->hash(
            route: 'canonical',
            rootHash: 'root',
            sql: 'select * from posts where id = ?',
            bindings: [42],
            namespace: 'u',
        );
        $string = $identity->hash(
            route: 'canonical',
            rootHash: 'root',
            sql: 'select * from posts where id = ?',
            bindings: ['42'],
            namespace: 'u',
        );

        $this->assertSame(32, strlen($integer));
        $this->assertNotSame($integer, $string);
        $this->assertNotSame(
            $identity->hash('canonical', 'root', 'select * from posts where id = ?', [1], 'u'),
            $identity->hash('canonical', 'root', 'select * from posts where id = ?', [1.0], 'u'),
        );
        $this->assertNotSame(
            $identity->hash('canonical', 'root', 'select * from posts where id = ?', [null], 'u'),
            $identity->hash('canonical', 'root', 'select * from posts where id = ?', [''], 'u'),
        );
        $sql = 'select * from posts where id = ? and author_id = ?';
        $this->assertNotSame(
            $identity->hash('canonical', 'root', $sql, [42, 7], 'u'),
            $identity->hash('canonical', 'root', $sql, [7, 42], 'u'),
        );
        $this->assertSame(
            $string,
            $identity->hash('canonical', 'root', 'select * from posts where id = ?', [new class implements \Stringable
            {
                public function __toString(): string
                {
                    return '42';
                }
            }], 'u'),
        );

        $this->expectException(\InvalidArgumentException::class);
        $identity->hash('canonical', 'root', 'select * from posts where id = ?', [new \stdClass], 'u');
    }

    public function test_tags_use_a_separate_domain_and_validate_input(): void
    {
        $identity = new QueryIdentity;

        $this->assertSame(32, strlen($identity->tagHash('homepage')));
        $this->assertSame('g' . $identity->tagHash('homepage'), $identity->namespace('homepage'));
        $this->assertSame('u', $identity->namespace(null));

        $this->expectException(\InvalidArgumentException::class);
        $identity->tagHash('');
    }

    public function test_laravel_prepared_bindings_are_hashable_without_additional_normalization(): void
    {
        $connection = $this->app['db']->connection();
        $query = $connection->query()
            ->from('posts')
            ->where('created_at', new \DateTimeImmutable('2026-08-04 12:34:56+10:00'))
            ->where('published', true);
        $bindings = $connection->prepareBindings($query->getBindings());

        $this->assertSame(['2026-08-04 12:34:56', 1], $bindings);
        $this->assertSame(32, strlen((new QueryIdentity)->hash(
            route: 'canonical',
            rootHash: 'root',
            sql: $query->toSql(),
            bindings: $bindings,
            namespace: 'u',
        )));
    }

    public function test_unique_tags_do_not_retain_process_lifetime_state(): void
    {
        $identity = new QueryIdentity;
        $before = memory_get_usage(false);

        for ($index = 0; $index < 50_000; $index++) {
            $identity->namespace("tenant-{$index}");
        }

        $this->assertLessThan(2 * 1_024 * 1_024, memory_get_usage(false) - $before);
    }
}
