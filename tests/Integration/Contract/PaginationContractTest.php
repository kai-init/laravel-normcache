<?php

namespace NormCache\Tests\Integration\Contract;

use Illuminate\Support\Facades\Event;
use NormCache\Events\QueryCacheHit;
use NormCache\Events\QueryCacheMiss;
use NormCache\Tests\Concerns\NativeReadAssertions;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\TestCase;

/**
 * Behavioral and contract tests: paginate(), simplePaginate(), and cursorPaginate()
 * correctly use value payloads for totals, handle multi-page navigation/cursors,
 * and respect invalidation while maintaining exact parity with native Eloquent.
 */
final class PaginationContractTest extends TestCase
{
    use NativeReadAssertions;

    public function test_paginate(): void
    {
        $this->createAuthors(5);

        $this->contract(
            fn() => Author::orderBy('id')->paginate(2),
            fn() => Author::withoutCache()->orderBy('id')->paginate(2),
        );

        $this->contract(
            fn() => Author::orderBy('id')->paginate(2, ['*'], 'page', 2),
            fn() => Author::withoutCache()->orderBy('id')->paginate(2, ['*'], 'page', 2),
        );
    }

    public function test_paginate_empty(): void
    {
        $this->contract(
            fn() => Author::where('name', 'nobody')->paginate(10),
            fn() => Author::withoutCache()->where('name', 'nobody')->paginate(10),
        );
    }

    public function test_paginate_with_column_selection(): void
    {
        $this->createAuthors(5);
        $this->sqlContract(
            fn() => Author::orderBy('id')->paginate(10, ['id', 'name']),
            fn() => Author::withoutCache()->orderBy('id')->paginate(10, ['id', 'name']),
        );
    }

    public function test_paginate_with_distinct_returns_correct_total(): void
    {
        $this->createAuthors(5);
        $this->sqlContract(
            fn() => Author::distinct()->orderBy('id')->paginate(2),
            fn() => Author::withoutCache()->distinct()->orderBy('id')->paginate(2),
        );
    }

    public function test_simple_paginate(): void
    {
        $this->createAuthors(5);

        $this->contract(
            fn() => Author::orderBy('id')->simplePaginate(2),
            fn() => Author::withoutCache()->orderBy('id')->simplePaginate(2),
        );

        $this->contract(
            fn() => Author::orderBy('id')->simplePaginate(2, ['*'], 'page', 2),
            fn() => Author::withoutCache()->orderBy('id')->simplePaginate(2, ['*'], 'page', 2),
        );
    }

    public function test_simple_paginate_invalidates_on_change(): void
    {
        $this->createAuthors(3);

        Author::orderBy('id')->simplePaginate(2); // Warm cache

        Event::fake([QueryCacheHit::class]);
        Author::orderBy('id')->simplePaginate(2);
        Event::assertDispatched(QueryCacheHit::class);

        Author::first()->update(['name' => 'Updated Name']);

        Event::fake([QueryCacheMiss::class]);
        Author::orderBy('id')->simplePaginate(2);
        Event::assertDispatched(QueryCacheMiss::class);
    }

    public function test_cursor_paginate(): void
    {
        $this->createAuthors(5);

        $this->contract(
            fn() => Author::orderBy('id')->cursorPaginate(2),
            fn() => Author::withoutCache()->orderBy('id')->cursorPaginate(2),
        );

        $p1 = Author::withoutCache()->orderBy('id')->cursorPaginate(2);
        $cursor = $p1->nextCursor();

        $this->contract(
            fn() => Author::orderBy('id')->cursorPaginate(2, ['*'], 'cursor', $cursor),
            fn() => Author::withoutCache()->orderBy('id')->cursorPaginate(2, ['*'], 'cursor', $cursor),
        );
    }

    public function test_cursor_paginate_invalidates_on_change(): void
    {
        $this->createAuthors(3);

        Author::orderBy('id')->cursorPaginate(2); // Warm cache

        Event::fake([QueryCacheHit::class]);
        Author::orderBy('id')->cursorPaginate(2);
        Event::assertDispatched(QueryCacheHit::class);

        Author::first()->update(['name' => 'Updated Name']);

        Event::fake([QueryCacheMiss::class]);
        Author::orderBy('id')->cursorPaginate(2);
        Event::assertDispatched(QueryCacheMiss::class);
    }

    public function test_complex_simple_paginate_without_cache(): void
    {
        $author = Author::create(['name' => 'Author']);
        $author->posts()->create(['title' => 'Post 1']);
        $author->posts()->create(['title' => 'Post 2']);

        $this->bypassContract(
            fn() => Author::join('posts', 'authors.id', '=', 'posts.author_id')
                ->select('authors.*')
                ->withoutCache()
                ->simplePaginate(1),
            fn() => Author::join('posts', 'authors.id', '=', 'posts.author_id')
                ->select('authors.*')
                ->simplePaginate(1),
            reason: 'explicit_without_cache',
        );
    }

    public function test_complex_cursor_paginate_without_cache(): void
    {
        $author = Author::create(['name' => 'Author']);
        $author->posts()->create(['title' => 'Post 1']);
        $author->posts()->create(['title' => 'Post 2']);

        $this->bypassContract(
            fn() => Author::join('posts', 'authors.id', '=', 'posts.author_id')
                ->select('authors.*')
                ->orderBy('authors.id')
                ->withoutCache()
                ->cursorPaginate(1),
            fn() => Author::join('posts', 'authors.id', '=', 'posts.author_id')
                ->select('authors.*')
                ->orderBy('authors.id')
                ->cursorPaginate(1),
            reason: 'explicit_without_cache',
        );
    }

    private function createAuthors(int $count): void
    {
        for ($i = 1; $i <= $count; $i++) {
            Author::create(['name' => "Author {$i}"]);
        }
    }
}
