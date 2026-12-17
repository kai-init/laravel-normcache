<?php

namespace NormCache\Tests\Integration\Cache\Dependencies;

use NormCache\Tests\Concerns\NativeReadAssertions;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\Fixtures\Models\Tag;
use NormCache\Tests\TestCase;

final class UnionDependencyTest extends TestCase
{
    use NativeReadAssertions;

    public function test_same_table_union_reads_current_rows_after_a_write(): void
    {
        $first = Author::create(['name' => 'First']);
        $second = Author::create(['name' => 'Second']);
        $read = fn(): array => Author::query()->toBase()
            ->select(['id', 'name'])
            ->where('id', $first->getKey())
            ->union(
                Author::query()->toBase()
                    ->select(['id', 'name'])
                    ->where('id', $second->getKey()),
            )
            ->orderBy('id')
            ->pluck('name')
            ->all();

        $this->assertSame(['First', 'Second'], $read());
        $this->assertSqlRead($read);

        Author::whereKey($second->getKey())->update(['name' => 'Changed']);

        $this->assertSame(['First', 'Changed'], $read());
    }

    public function test_cross_table_union_reads_both_tables_on_every_call(): void
    {
        Author::create(['name' => 'Author']);
        Tag::create(['name' => 'Tag']);
        $read = fn(): array => Author::query()->toBase()
            ->select('name')
            ->union(Tag::query()->toBase()->select('name'))
            ->orderBy('name')
            ->pluck('name')
            ->all();

        $this->assertSame(['Author', 'Tag'], $read());
        $this->assertSqlRead($read);

        Tag::create(['name' => 'Second Tag']);

        $this->assertSame(['Author', 'Second Tag', 'Tag'], $read());
    }

    public function test_nested_union_reads_live_rows_after_an_inner_insert(): void
    {
        $author = Author::create(['name' => 'Author']);
        Post::create(['title' => 'Post', 'author_id' => $author->getKey()]);
        $read = function (): array {
            $authorIds = Author::query()->toBase()
                ->select('id')
                ->where('name', 'Missing')
                ->union(
                    Tag::query()->toBase()
                        ->select('id')
                        ->where('name', 'Included'),
                );

            return RawPost::query()->toBase()
                ->whereIn('author_id', $authorIds)
                ->orderBy('id')
                ->pluck('title')
                ->all();
        };

        $this->assertSame([], $read());
        $this->assertSqlRead($read);

        Tag::create(['id' => $author->getKey(), 'name' => 'Included']);

        $this->assertSame(['Post'], $read());
    }
}
