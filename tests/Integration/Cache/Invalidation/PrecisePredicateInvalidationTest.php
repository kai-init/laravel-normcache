<?php

namespace NormCache\Tests\Integration\Cache\Invalidation;

use Illuminate\Support\Facades\DB;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\TestCase;

final class PrecisePredicateInvalidationTest extends TestCase
{
    public function test_replaced_bindings_do_not_invalidate_only_the_original_ids(): void
    {
        $this->assertWarmRowsAfterUpdate(
            static fn() => Author::where('id', 101)->orWhere('id', 103)->toBase()
                ->setBindings([102, 103])->update(['name' => 'updated']),
            [102, 103],
            [101, 102, 103, 104],
        );
    }

    public function test_limited_sqlite_mutations_include_rows_selected_by_the_union(): void
    {
        if (DB::connection()->getDriverName() !== 'sqlite') {
            $this->markTestSkipped('SQLite compiles limited mutations using a rowid subquery.');
        }

        Author::insert([['id' => 1, 'name' => 'First'], ['id' => 2, 'name' => 'Second']]);
        $query = static fn() => Author::where('id', 1)->orWhere('id', 3)->limit(2)
            ->union(DB::table('authors')->select('rowid')->where('id', 2));

        $this->assertSame('Second', Author::findOrFail(2)->name);
        $this->assertSame(2, $query()->update(['name' => 'Updated']));
        $this->assertSame('Updated', Author::findOrFail(2)->name);
        $this->assertSame(2, $query()->delete());
        $this->assertNull(Author::find(2));
    }

    public function test_nested_primary_key_update_preserves_unaffected_warm_rows(): void
    {
        $this->assertWarmRowsAfterUpdate(
            static fn() => Author::query()
                ->where(function ($group): void {
                    $group->whereIn('id', [101, 102])->where('id', 101);
                })
                ->update(['name' => 'updated']),
            [101],
            [101],
        );
    }

    public function test_bounded_or_update_preserves_unaffected_rows_and_sql_precedence(): void
    {
        $this->assertWarmRowsAfterUpdate(
            static fn() => Author::query()
                ->where('id', 101)
                ->orWhere('id', 102)
                ->where('name', 'chosen')
                ->update(['name' => 'updated']),
            [101, 102],
            [101, 102],
        );
    }

    public function test_unbounded_or_update_still_invalidates_the_entire_table(): void
    {
        $this->assertWarmRowsAfterUpdate(
            static fn() => Author::query()
                ->where('id', 101)
                ->orWhere('name', 'chosen')
                ->update(['name' => 'updated']),
            [101, 102, 103],
            [101, 102, 103, 104],
        );
    }

    /**
     * @param  list<int>  $updatedIds
     * @param  list<int>  $reloadedIds
     */
    private function assertWarmRowsAfterUpdate(callable $write, array $updatedIds, array $reloadedIds): void
    {
        $initial = [101 => 'first', 102 => 'chosen', 103 => 'chosen', 104 => 'spare'];
        foreach ($initial as $id => $name) {
            DB::table('authors')->insert(['id' => $id, 'name' => $name]);
        }
        $read = static fn() => Author::query()
            ->whereBetween('id', [101, 104])
            ->orderBy('id')
            ->get()
            ->pluck('name', 'id')
            ->all();

        $this->assertSame($initial, $read());
        [, $warmSql] = $this->captureSql($read);
        $this->assertSame([], $warmSql);

        $this->assertSame(count($updatedIds), $write());

        [$first, $refreshSql] = $this->captureSql($read);
        [$repeated, $repeatSql] = $this->captureSql($read);

        $expected = array_replace($initial, array_fill_keys($updatedIds, 'updated'));
        $native = DB::table('authors')->whereBetween('id', [101, 104])->orderBy('id')->pluck('name', 'id')->all();

        $this->assertSame($expected, $native);
        $this->assertSame($native, $first);
        $this->assertSame($native, $repeated);
        $this->assertSame([], $repeatSql);

        $rowQueries = array_values(array_filter($refreshSql, static fn(array $row): bool => preg_match(
            '/^\s*select\s+\*\s+from\s+/i',
            $row['query'],
        ) === 1));
        $this->assertCount(1, $rowQueries);
        $this->assertIntegerPrimaryKeyBatch($rowQueries[0], $reloadedIds);
    }

    /** @return array{mixed, list<array{query: string, bindings: array}>} */
    private function captureSql(callable $read): array
    {
        DB::flushQueryLog();
        DB::enableQueryLog();

        try {
            $rows = $read();

            return [$rows, DB::getQueryLog()];
        } finally {
            DB::disableQueryLog();
        }
    }
}
