<?php

namespace NormCache\Tests\Integration\Database;

use Illuminate\Support\Facades\DB;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Comment;
use NormCache\Tests\Fixtures\Models\NewFromBuilderOverridingPost;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\Fixtures\Models\Tag;
use NormCache\Tests\TestCase;

final class LaravelBehaviorTest extends TestCase
{
    public function test_pagination_and_eager_loading_preserve_pivot_hydration(): void
    {
        $author = Author::query()->create(['name' => 'Author']);
        $post = Post::query()->create([
            'title' => 'Post',
            'views' => 12,
            'published' => true,
            'author_id' => $author->getKey(),
        ]);
        Comment::query()->create([
            'body' => 'Comment',
            'commentable_type' => Post::class,
            'commentable_id' => $post->getKey(),
        ]);
        $tag = Tag::query()->create(['name' => 'Tag']);
        $post->tags()->attach($tag);

        $load = fn() => Post::query()
            ->with(['author', 'comments', 'tags'])
            ->paginate(10);
        $cold = $load();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $warm = $load();
        DB::disableQueryLog();

        $this->assertSame($cold->total(), $warm->total());
        $this->assertSame(
            $cold->getCollection()->toArray(),
            $warm->getCollection()->toArray(),
        );
        $this->assertSame($post->getKey(), $warm[0]->tags[0]->pivot->taggable_id);
        $queries = DB::getQueryLog();
        $this->assertCount(1, $queries);
        $this->assertStringContainsString('inner join', $queries[0]['query']);
    }

    public function test_cached_rows_still_use_laravels_new_from_builder_hydration_path(): void
    {
        $author = Author::query()->create(['name' => 'Author']);
        $post = NewFromBuilderOverridingPost::query()->create([
            'title' => 'Hydrated',
            'views' => 0,
            'published' => true,
            'author_id' => $author->getKey(),
        ]);
        NewFromBuilderOverridingPost::$newFromBuilderCalls = 0;

        $read = fn() => NewFromBuilderOverridingPost::query()->findOrFail($post->getKey());
        $read();
        $this->assertSame(1, NewFromBuilderOverridingPost::$newFromBuilderCalls);

        $this->assertWarmCacheHit($read);
        $this->assertSame(2, NewFromBuilderOverridingPost::$newFromBuilderCalls);
    }

    public function test_mutating_a_connection_database_changes_its_table_identity(): void
    {
        if (DB::connection()->getDriverName() !== 'sqlite') {
            $this->markTestSkipped('This test switches between SQLite database files.');
        }

        $author = Author::query()->create(['name' => 'Author']);
        $post = Post::query()->create([
            'title' => 'Tenant one',
            'views' => 0,
            'published' => true,
            'author_id' => $author->getKey(),
        ]);
        $connection = DB::connection();
        $originalDatabase = (string) $connection->getDatabaseName();
        $originalPdo = $connection->getPdo();
        $resolver = $this->app->make(TableIdentityResolver::class);
        $firstIdentity = $resolver->resolve($connection, 'posts');
        $this->assertSame(
            'Tenant one',
            Post::query()->toBase()->where('id', $post->getKey())->first()?->title,
        );

        $database = sys_get_temp_dir() . '/normcache-tenant-' . getmypid() . '.sqlite';
        copy($originalDatabase, $database);
        $tenantPdo = new \PDO('sqlite:' . $database);
        $tenantPdo->exec("update posts set title = 'Tenant two' where id = {$post->getKey()}");

        try {
            $connection->setDatabaseName($database);
            $connection->setPdo($tenantPdo);
            $secondIdentity = $resolver->resolve($connection, 'posts');

            $this->assertNotSame($firstIdentity?->hash, $secondIdentity?->hash);
            $this->assertSame(
                'Tenant two',
                Post::query()->toBase()->withoutCache()->where('id', $post->getKey())->first()?->title,
            );
            $this->assertSame(
                'Tenant two',
                Post::query()->toBase()->where('id', $post->getKey())->first()?->title,
            );
        } finally {
            $connection->setDatabaseName($originalDatabase);
            $connection->setPdo($originalPdo);
            @unlink($database);
        }
    }
}
