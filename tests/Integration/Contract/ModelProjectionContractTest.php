<?php

namespace NormCache\Tests\Integration\Contract;

use Illuminate\Support\Carbon;
use NormCache\Tests\Concerns\NativeReadAssertions;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\TestCase;

final class ModelProjectionContractTest extends TestCase
{
    use NativeReadAssertions;

    private function author(): Author
    {
        return Author::create(['name' => 'Alice']);
    }

    public function test_class_defined_casts_are_preserved_on_cached_model_reads(): void
    {
        $author = $this->author();
        Post::create([
            'title' => 'T',
            'views' => 42,
            'published' => true,
            'metadata' => ['x' => 1],
            'author_id' => $author->id,
        ]);

        $this->contract(
            fn() => Post::query()->get()->first(),
            fn() => Post::withoutCache()->get()->first(),
        );

        Post::query()->get();
        $warm = Post::query()->get()->first();

        $this->assertIsBool($warm->published);
        $this->assertTrue($warm->published);
        $this->assertIsInt($warm->views);
        $this->assertSame(['x' => 1], $warm->metadata);
        $this->assertInstanceOf(Carbon::class, $warm->created_at);
    }

    public function test_runtime_casts_are_applied_on_cached_model_reads(): void
    {
        $author = $this->author();
        Post::create(['title' => 'T', 'views' => 42, 'author_id' => $author->id]);

        $this->contract(
            fn() => Post::withCasts(['views' => 'string'])->get()->first(),
            fn() => Post::withoutCache()->withCasts(['views' => 'string'])->get()->first(),
        );

        Post::withCasts(['views' => 'string'])->get();
        $warm = Post::withCasts(['views' => 'string'])->get()->first();

        $this->assertIsString($warm->views);
        $this->assertSame('42', $warm->views);
    }

    public function test_add_select_column_is_accessible_on_native_model_reads(): void
    {
        $author = $this->author();
        Post::create(['title' => 'Hello', 'views' => 7, 'author_id' => $author->id]);

        $this->sqlContract(
            fn() => Post::select('id')->addSelect('title')->get()->first(),
            fn() => Post::withoutCache()->select('id')->addSelect('title')->get()->first(),
        );

        Post::select('id')->addSelect('title')->get();
        $warm = Post::select('id')->addSelect('title')->get()->first();

        $this->assertSame('Hello', $warm->title);
        $this->assertNull($warm->getRawOriginal('views'));
    }

    public function test_select_raw_alias_is_accessible_on_native_model_reads(): void
    {
        $author = $this->author();
        Post::create(['title' => 'T', 'views' => 10, 'author_id' => $author->id]);
        Post::create(['title' => 'T', 'views' => 20, 'author_id' => $author->id]);
        $query = fn() => Post::selectRaw('MAX(views) as max_views')
            ->get()
            ->first();
        $native = fn() => Post::withoutCache()
            ->selectRaw('MAX(views) as max_views')
            ->get()
            ->first();

        $this->sqlContract($query, $native);
        $warm = $query();

        $this->assertSame(20, (int) $warm->max_views);
    }
}
