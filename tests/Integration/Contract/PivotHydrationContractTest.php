<?php

namespace NormCache\Tests\Integration\Contract;

use NormCache\Tests\Concerns\NativeReadAssertions;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\Fixtures\Models\Tag;
use NormCache\Tests\TestCase;

/**
 * Contract tests for pivot payloads captured on graph edges. These exercise batches
 * large enough to ensure a pivot payload is reconstructed independently for every
 * related model, without leaking one row's data into another.
 */
final class PivotHydrationContractTest extends TestCase
{
    use NativeReadAssertions;

    public function test_belongs_to_many_pivot_hydration_matches_native_across_many_rows(): void
    {
        $author = Author::create(['name' => 'Alice']);
        $tags = collect(range(1, 5))->map(fn($i) => Tag::create(['name' => "Tag{$i}"]));

        foreach ($tags as $i => $tag) {
            $author->tags()->attach($tag->id, ['notes' => "note-{$i}"]);
        }

        $query = fn() => Author::with(['tags' => fn($q) => $q->withPivot('notes')])->get();
        $native = fn() => Author::withoutCache()->with(['tags' => fn($q) => $q->withPivot('notes')])->get();

        $this->sqlContract($query, $native);

        // Guard against the clone-per-row optimization leaking row 1's pivot data into rows 2..N.
        $warm = $query()->first()->tags->sortBy('id')->values();
        foreach ($warm as $i => $tag) {
            $this->assertSame("note-{$i}", $tag->pivot->notes);
            $this->assertTrue($tag->pivot->exists);
            $this->assertSame($author->id, $tag->pivot->author_id);
            $this->assertSame($tag->id, $tag->pivot->tag_id);
        }
    }

    public function test_morph_to_many_pivot_hydration_matches_native_across_many_rows(): void
    {
        $author = Author::create(['name' => 'Alice']);
        $post = Post::create(['title' => 'Hello', 'author_id' => $author->id]);
        $tags = collect(range(1, 4))->map(fn($i) => Tag::create(['name' => "MTag{$i}"]));

        foreach ($tags as $tag) {
            $post->tags()->attach($tag->id);
        }

        $query = fn() => Post::with('tags')->get();
        $native = fn() => Post::withoutCache()->with('tags')->get();

        $this->sqlContract($query, $native);

        $warm = $query()->first()->tags->sortBy('id')->values();
        $this->assertSame($tags->pluck('id')->sort()->values()->all(), $warm->pluck('id')->all());
        foreach ($warm as $tag) {
            $this->assertSame($post->id, $tag->pivot->taggable_id);
            $this->assertSame(Post::class, $tag->pivot->taggable_type);
        }
    }

    public function test_pivot_hydration_matches_native_on_cache_miss_path(): void
    {
        $author = Author::create(['name' => 'Alice']);
        $tags = collect(range(1, 3))->map(fn($i) => Tag::create(['name' => "Tag{$i}"]));

        foreach ($tags as $i => $tag) {
            $author->tags()->attach($tag->id, ['notes' => "note-{$i}"]);
        }

        $query = fn() => $author->tags()->withPivot('notes')->get();
        $native = fn() => $author->tags()->withoutCache()->withPivot('notes')->get();

        $this->sqlContract($query, $native);
    }

    public function test_pivot_mutations_remain_visible_and_never_pollute_shared_rows(): void
    {
        $author = Author::create(['name' => 'Alice']);
        $tag = Tag::create(['name' => 'First']);
        $other = Tag::create(['name' => 'Other']);
        $read = fn() => $author->tags()->withPivot('notes')->get();
        Tag::findOrFail($tag->id);
        $this->assertTrue($read()->isEmpty());
        $author->tags()->attach($tag, ['notes' => 'A']);
        $this->assertSame('A', $read()->first()->pivot->notes);
        $author->tags()->updateExistingPivot($tag, ['notes' => 'B']);
        $this->assertSame('B', $read()->first()->pivot->notes);
        $this->assertFalse(Tag::findOrFail($tag->id)->relationLoaded('pivot'));
        $author->tags()->sync([$other->id]);
        $this->assertSame([$other->id], $read()->modelKeys());
        $author->tags()->detach($other);
        $this->assertTrue($read()->isEmpty());
    }
}
