<?php

namespace NormCache\Tests\Integration\Cache\Dependencies;

use Illuminate\Database\Eloquent\Model;
use Illuminate\Support\Facades\DB;
use NormCache\Tests\Concerns\NativeReadAssertions;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\Comment;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Traits\Cacheable;
use PHPUnit\Framework\Attributes\DataProvider;

final class PostTitlesView extends Model
{
    use Cacheable;

    protected $table = 'post_titles';
}

final class NativeDependencyReadTest extends TestCase
{
    use NativeReadAssertions;

    private int $postId;

    protected function setUp(): void
    {
        parent::setUp();

        $author = Author::query()->create(['name' => 'Author']);
        $this->postId = (int) RawPost::query()->toBase()->insertGetId([
            'title' => 'Post',
            'views' => 0,
            'published' => true,
            'author_id' => $author->getKey(),
            'created_at' => now(),
            'updated_at' => now(),
        ]);
        Comment::query()->toBase()->insert([
            'body' => 'Before',
            'commentable_type' => 'post',
            'commentable_id' => $this->postId,
            'created_at' => now(),
            'updated_at' => now(),
        ]);
    }

    public function test_join_result_misses_after_any_dependency_version_changes(): void
    {
        $read = fn() => RawPost::query()->toBase()
            ->join('comments', 'comments.commentable_id', '=', 'posts.id')
            ->select(['posts.id', 'comments.body'])
            ->get();

        $read();
        $read();
        Comment::query()->toBase()->where('commentable_id', $this->postId)->update(['body' => 'After']);

        DB::flushQueryLog();
        DB::enableQueryLog();
        $result = $read();
        DB::disableQueryLog();

        $this->assertSame('After', $result[0]->body);
        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_predicate_subquery_reads_live_related_rows(): void
    {
        $read = fn() => RawPost::query()->toBase()
            ->whereExists(function ($query) {
                $query->from('comments')
                    ->whereColumn('comments.commentable_id', 'posts.id')
                    ->where('comments.body', 'Before');
            })
            ->get();

        $this->assertCount(1, $read());
        $this->assertCount(1, $read());

        Comment::query()->toBase()->where('commentable_id', $this->postId)->update(['body' => 'After']);

        DB::flushQueryLog();
        DB::enableQueryLog();
        $result = $read();
        DB::disableQueryLog();

        $this->assertCount(0, $result);
        $this->assertCount(1, DB::getQueryLog());
    }

    public static function subqueryShapes(): iterable
    {
        yield 'where in' => [static fn($query) => $query->whereIn(
            'id', Comment::query()->toBase()->select('commentable_id'),
        )];
        yield 'raw predicate' => [static fn($query) => $query->whereRaw(
            'exists (select 1 from comments where comments.commentable_id = posts.id)',
        )];
        yield 'derived table' => [static fn($query) => $query->whereRaw(
            'exists (select 1 from (select commentable_id from comments) as recent_comments where recent_comments.commentable_id = posts.id)',
        )];
        yield 'raw ordering' => [static fn($query) => $query->orderByRaw(
            '(select count(*) from comments where comments.commentable_id = posts.id) desc',
        )->orderByDesc('id')];
    }

    #[DataProvider('subqueryShapes')]
    public function test_subqueries_bypass_cache_and_reflect_related_deletions(callable $shape): void
    {
        RawPost::create(['title' => 'Other', 'author_id' => Author::query()->value('id')]);

        $rows = static fn($query): array => $shape($query)->get()->map(static fn($row): array => (array) $row)->all();
        $read = static fn() => $rows(RawPost::query()->toBase());
        $native = static fn() => $rows(DB::table('posts'));
        $before = $native();

        $this->assertCount(1, $this->bypassContract($read, $native, reason: 'unsupported_query_shape'));
        $this->assertCount(1, $this->sqlContract(
            static fn() => $rows(RawPost::query()->toBase()->withoutCache()),
            $native,
            mutate: fn() => Comment::query()->toBase()->where('commentable_id', $this->postId)->delete(),
        ));

        $after = $read();
        $this->assertNotSame($before, $after);
        $this->assertSame($native(), $after);
    }

    public function test_direct_root_calculated_projection_runs_native_sql(): void
    {
        $read = fn() => RawPost::query()->toBase()
            ->selectRaw('upper(title) as heading')
            ->where('id', $this->postId)
            ->get();

        $this->assertSame('POST', $read()[0]->heading);

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('POST', $read()[0]->heading);
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_without_cache_keeps_random_bytes_fresh(): void
    {
        $this->createSqliteFunction(
            'random_bytes',
            static fn(int $length): string => bin2hex(\random_bytes($length)),
        );
        $read = fn(): string => (string) RawPost::query()->toBase()
            ->withoutCache()
            ->selectRaw('random_bytes(16) as value')
            ->where('id', $this->postId)
            ->value('value');

        $first = $read();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $second = $read();
        DB::disableQueryLog();

        $this->assertNotSame($first, $second);
        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_without_cache_keeps_time_functions_fresh(): void
    {
        $this->createSqliteFunction(
            'now',
            static fn(): string => (string) hrtime(true),
        );
        $read = fn() => Author::query()->withoutCache()->selectRaw('now() as value')->value('value');

        $read();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $read();
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    private function createSqliteFunction(string $name, callable $callback): void
    {
        $pdo = DB::connection()->getPdo();

        if (method_exists($pdo, 'createFunction')) {
            $pdo->createFunction($name, $callback);
        } elseif (method_exists($pdo, 'sqliteCreateFunction')) {
            /** @var \PDO $pdo */
            $pdo->sqliteCreateFunction($name, $callback);
        }
    }

    public function test_unnamed_custom_connection_bypasses_without_a_source_scope(): void
    {
        $name = 'unnamed-source';
        $connection = DB::connection();
        $config = $connection->getConfig();
        unset($config['name']);
        config()->set("database.connections.{$name}", $config);
        DB::extend($name, static fn() => new $connection(
            $connection->getPdo(),
            $connection->getDatabaseName(),
            $connection->getTablePrefix(),
            $config,
        ));
        DB::purge($name);

        try {
            $read = fn() => RawPost::on($name)->whereKey($this->postId)->firstOrFail();
            $this->assertSame('Post', $read()->title);

            $connection = DB::connection($name);
            $connection->flushQueryLog();
            $connection->enableQueryLog();
            $this->assertSame('Post', $read()->title);
            $connection->disableQueryLog();

            $this->assertCount(1, $connection->getQueryLog());
        } finally {
            DB::disconnect($name);
            DB::purge($name);
            DB::forgetExtension($name);
        }
    }

    public function test_bypassed_database_views_read_the_current_values(): void
    {
        DB::statement('create view post_titles as select id, title from posts');

        $explicit = fn() => PostTitlesView::query()->toBase()
            ->withoutCache()
            ->where('id', $this->postId)
            ->first();
        $this->assertSame('Post', $explicit()?->title);
        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Post', $explicit()?->title);
        DB::disableQueryLog();
        $this->assertCount(1, DB::getQueryLog());

        RawPost::query()->toBase()->where('id', $this->postId)->update(['title' => 'After']);
        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('After', $explicit()?->title);
        DB::disableQueryLog();
        $this->assertCount(1, DB::getQueryLog());
    }
}
