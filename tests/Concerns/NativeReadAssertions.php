<?php

namespace NormCache\Tests\Concerns;

use Illuminate\Support\Facades\DB;

trait NativeReadAssertions
{
    protected function sqlContract(callable $query, callable $native, ?callable $mutate = null): array
    {
        $this->cacheManager()->flushAll();

        $expected = $this->nativeResult($native);
        $this->assertSame($expected, $this->normalize($query()));
        [$actual, $queries] = $this->readWithSql($query);
        $this->assertSame($expected, $this->normalize($actual));

        if ($mutate !== null) {
            $mutate();
            $expected = $this->nativeResult($native);
            $this->assertSame($expected, $this->normalize($query()));
            [$actual] = $this->readWithSql($query);
            $this->assertSame($expected, $this->normalize($actual));
        }

        return $queries;
    }

    protected function assertSqlRead(callable $query): void
    {
        $this->readWithSql($query);
    }

    private function readWithSql(callable $query): array
    {
        DB::flushQueryLog();
        DB::enableQueryLog();
        try {
            $result = $query();
            $queries = DB::getQueryLog();
        } finally {
            DB::disableQueryLog();
        }

        $this->assertNotSame([], $queries, 'Expected the operation to execute SQL.');

        return [$result, $queries];
    }
}
