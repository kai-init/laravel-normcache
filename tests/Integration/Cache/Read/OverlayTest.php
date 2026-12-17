<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Support\Facades\DB;
use NormCache\Facades\NormCache;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\TestCase;

final class OverlayTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        Author::insert(array_map(
            static fn(int $id) => ['id' => $id, 'name' => 'Original'],
            range(1000000000, 1000000099),
        ));
    }

    public function test_overlay_survives_row_eviction_and_corruption_falls_back_to_selective_repair(): void
    {
        $read = fn() => Author::orderBy('id')->get();
        $expected = $read()->modelKeys();
        [$entry] = $this->cacheQueryKeysWithField('r');
        $table = app(TableIdentityResolver::class)->resolve(DB::connection(), 'authors');
        $key = $this->cacheKeys()->row($table, '0', 'i:' . $expected[7]);
        $this->deleteCacheKeys($key);

        DB::enableQueryLog();
        $this->assertSame($expected, $read()->modelKeys());
        $this->assertSame([], DB::getQueryLog());
        $this->writeCacheField($entry, 'r', 'broken');
        $this->assertSame($expected, $read()->modelKeys());
        $this->assertCount(1, DB::getQueryLog());
        $this->assertIntegerPrimaryKeyBatch(DB::getQueryLog()[0], [$expected[7]]);
    }

    public function test_precise_manual_write_replaces_the_overlay_and_preserves_unrelated_rows(): void
    {
        $read = fn() => Author::orderBy('id')->get();
        $read();
        [$entry] = $this->cacheQueryKeysWithField('r');
        $id = 1000000000;
        DB::table('authors')->where('id', $id)->update(['name' => 'New']);
        $this->assertTrue(NormCache::invalidateRows(Author::class, [$id, (string) $id]));

        DB::enableQueryLog();
        $this->assertSame('New', $read()->first()->name);
        $this->assertCount(2, DB::getQueryLog());
        $this->assertIntegerPrimaryKeyBatch(DB::getQueryLog()[1], [$id]);
        $this->assertSame([$entry], $this->cacheQueryKeysWithField('r'));
        $this->assertSame('New', $read()->first()->name);
        $this->assertCount(2, DB::getQueryLog());

        Author::where('id', '>', $id)->delete();
        $this->assertSame([$id], $read()->modelKeys());
        $this->assertNull($this->cacheStore()->readHashField($entry, 'r'));
        $this->assertSame([$entry], $this->cacheQueryKeysWithField('m'));
    }

    public function test_global_flush_rejects_the_previous_overlay(): void
    {
        $read = fn() => Author::orderBy('id')->get()->first()->name;
        $this->assertSame('Original', $read());
        $this->assertCount(1, $this->cacheQueryKeysWithField('r'));
        DB::table('authors')->update(['name' => 'After']);
        NormCache::flushAll();
        $this->assertSame('After', $read());
    }
}
