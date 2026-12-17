<?php

namespace NormCache\Tests\Unit;

use NormCache\Support\QueryIdentity;
use NormCache\Tests\UnitTestCase;
use NormCache\Values\QueryPlan;
use NormCache\Values\TableIdentity;

final class IdentityStabilityTest extends UnitTestCase
{
    public function test_field_encoding_cannot_collide_across_different_field_sets(): void
    {
        $this->assertNotSame(
            TableIdentity::encodeFields(['a:b', 'c']),
            TableIdentity::encodeFields(['a', 'b:c']),
        );
        $this->assertSame('2:ab0:1:c', TableIdentity::encodeFields(['ab', '', 'c']));
    }

    public function test_query_hash_is_stable_per_route_for_prepared_bindings(): void
    {
        $identity = new QueryIdentity;

        $hash = static fn(string $route): string => $identity->hash(
            route: $route,
            rootHash: 'roothash',
            sql: 'select * from "posts" where "id" = ?',
            bindings: [42, 'x', null, 1, 1.5],
            namespace: 'u',
        );

        $this->assertSame('f745a2066eeaf48e0d4f0bdf6d5b3748', $hash(QueryPlan::CANONICAL));
        $this->assertSame('bc1ae9fd34e9bd91fd7fe9c0ebf65d10', $hash(QueryPlan::DIRECT_PK));
    }

    public function test_tag_and_table_digests_are_stable(): void
    {
        $identity = new QueryIdentity;

        $this->assertSame('70cf626fa4c84d4ae1d3931451bf301c', $identity->tagHash('homepage'));
        $this->assertSame(
            'ea39c04ed574bbcf1e021af790415455',
            TableIdentity::fromParts(
                driver: 'mysql',
                connection: 'conn',
                database: 'db',
                schema: 'sch',
                prefix: 'pre',
                table: 'posts',
            )->hash,
        );
    }
}
