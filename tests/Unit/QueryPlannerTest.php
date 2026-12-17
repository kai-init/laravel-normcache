<?php

namespace NormCache\Tests\Unit;

use Illuminate\Support\Facades\DB;
use NormCache\Planning\QueryPlanner;
use NormCache\Tests\Fixtures\Models\Post;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\UnitTestCase;
use NormCache\Values\PrimaryKeyMetadata;
use NormCache\Values\QueryPlan;
use PHPUnit\Framework\Attributes\DataProvider;

final class QueryPlannerTest extends UnitTestCase
{
    private QueryPlanner $planner;

    protected function setUp(): void
    {
        parent::setUp();

        DB::connection()->setDatabaseName('/tmp/test.sqlite');
        $this->planner = app(QueryPlanner::class);
    }

    public function test_root_wildcard_uses_canonical_rows(): void
    {
        $primaryKey = new PrimaryKeyMetadata('id', PrimaryKeyMetadata::INTEGER);
        $query = RawPost::query()->toBase()->from('posts');

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::CANONICAL, $plan->route);
        $this->assertEquals($primaryKey, $plan->primaryKey);
    }

    public function test_limited_root_wildcard_uses_canonical_route(): void
    {
        $query = RawPost::query()->toBase()->from('posts')->limit(20);

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::CANONICAL, $plan->route);
    }

    public function test_bare_alias_wildcard_uses_canonical_rows(): void
    {
        $query = RawPost::query()->toBase()->from('posts as p')->select('p.*');

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::CANONICAL, $plan->route);
    }

    public function test_literal_table_names_with_whitespace_cannot_hit_the_model_row(): void
    {
        foreach (["posts\tas\tp", "posts\nas p", 'posts p', ' posts as p', 'posts as p '] as $from) {
            $query = RawPost::query()->toBase()->from($from)->where('id', 42);

            $this->assertNull($this->planner->plan($query), $from);
        }
    }

    public function test_explicit_aliases_keep_the_table_hash_and_use_their_own_qualifier(): void
    {
        $plain = $this->planner->plan(RawPost::query()->toBase()->where('posts.id', 42));

        foreach (['posts  AS  p' => 'p', 'posts as other' => 'other'] as $from => $alias) {
            $query = RawPost::query()->toBase()->from($from)->select($alias . '.*')->where($alias . '.id', 42);
            $plan = $this->planner->plan($query);

            $this->assertSame(QueryPlan::DIRECT_PK, $plan?->route);
            $this->assertSame($plain->root->hash, $plan->root->hash);
        }
    }

    public function test_nested_local_predicates_can_use_normalized_rows(): void
    {
        $query = RawPost::query()->toBase()->where(fn($group) => $group
            ->whereIntegerInRaw('id', [1, 2])
            ->orWhere(fn($inner) => $inner->whereBetween('views', [5, 10])->whereNotNull('title')));

        $this->assertSame(QueryPlan::CANONICAL, $this->planner->plan($query)?->route);
    }

    public function test_full_text_predicates_can_use_normalized_rows(): void
    {
        $query = RawPost::query()->toBase()->whereFullText('title', 'caching');

        $this->assertSame(QueryPlan::CANONICAL, $this->planner->plan($query)?->route);
    }

    public function test_nested_raw_sql_expressions_and_subqueries_bypass_caching(): void
    {
        $ids = DB::table('authors')->select('id');
        foreach ([
            fn($group) => $group->whereRaw('views > ?', [1]),
            fn($group) => $group->where('views', '>', DB::raw('1')),
            fn($group) => $group->whereIn('author_id', $ids),
            fn($group) => $group->whereExists($ids),
            fn($group) => $group->where('author_id', '=', $ids),
        ] as $predicate) {
            $query = RawPost::query()->toBase()->where(fn($group) => $group->where('published', true)->orWhere($predicate));

            $this->assertNull($this->planner->plan($query));
        }
    }

    public function test_raw_ordering_uses_native_sql(): void
    {
        foreach ([
            RawPost::query()->toBase()->orderByRaw('2'),
            RawPost::query()->toBase()->orderBy(DB::raw('2')),
            RawPost::query()->toBase()->inOrderOf('id', [DB::raw('1')]),
        ] as $query) {
            $plan = $this->planner->plan($query);

            $this->assertNull($plan);
        }
    }

    public function test_in_order_of_skips_known_primary_key_sorting_while_filtered_where_in_keeps_it(): void
    {
        $inOrderOf = RawPost::query()->toBase()
            ->whereIn('id', [3, 1, 2])
            ->inOrderOf('id', [2, 3, 1]);
        $inOrderPlan = $this->planner->plan($inOrderOf);
        $this->assertSame(QueryPlan::CANONICAL, $inOrderPlan?->route);
        $this->assertNull($this->planner->knownPrimaryKeys($inOrderOf, $inOrderPlan));

        $filtered = RawPost::query()->toBase()
            ->whereIn('id', array_filter([0, 3, 0, 1]))
            ->orderBy('id');
        $filteredPlan = $this->planner->plan($filtered);
        $this->assertSame(QueryPlan::CANONICAL, $filteredPlan?->route);
        $this->assertSame(
            ['tokens' => ['i:1', 'i:3'], 'softDeleteMode' => null],
            $this->planner->knownPrimaryKeys($filtered, $filteredPlan),
        );
    }

    public function test_scalar_primary_key_wildcard_uses_direct_row(): void
    {
        $primaryKey = new PrimaryKeyMetadata('id', PrimaryKeyMetadata::INTEGER);
        $query = RawPost::query()->toBase()->from('posts')->where('id', 42)->limit(1);

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::DIRECT_PK, $plan->route);
        $this->assertEquals($primaryKey, $plan->primaryKey);
        $this->assertSame('i:42', $plan->primaryKeyToken);
    }

    public function test_primary_key_count_uses_the_scalar_route(): void
    {
        $query = RawPost::query()->toBase()->from('posts')->where('id', 42);
        $query->aggregate = ['function' => 'count', 'columns' => ['*']];

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::SCALAR, $plan?->route);
    }

    #[DataProvider('unsupportedProjections')]
    public function test_unsupported_projections_use_native_sql(callable $project): void
    {
        $query = $project(RawPost::query()->toBase()->from('posts'));

        $this->assertNull($this->planner->plan($query));
    }

    public static function unsupportedProjections(): array
    {
        return [
            'aliased column without predicate' => [fn($q) => $q->select(['id', 'title as heading'])],
            'bare columns by key' => [fn($q) => $q->where('id', 42)->select(['id', 'title'])],
            'root columns by key' => [fn($q) => $q->where('posts.id', 42)->select(['posts.id', 'posts.title'])],
            'alias columns by key' => [fn($q) => $q->from('posts as p')->where('p.id', 42)->select(['p.id', 'p.title'])],
            'original column after aliasing' => [fn($q) => $q->from('posts as p')->where('p.id', 42)->select(['posts.title'])],
            'original wildcard after aliasing' => [fn($q) => $q->from('posts as p')->where('p.id', 42)->select(['posts.*'])],
            'aliased column by key' => [fn($q) => $q->where('id', 42)->select(['id', 'title as heading'])],
            'raw expression by key' => [fn($q) => $q->where('id', 42)->select(['id', DB::raw('UPPER(title)')])],
            'ordered rows' => [fn($q) => $q->where('published', true)->orderBy('id')->select(['id', 'title'])],
            'raw projection' => [fn($q) => $q->where('published', true)->selectRaw('id, upper(title) as heading')],
        ];
    }

    #[DataProvider('directRowGuards')]
    public function test_direct_row_guards_keep_wildcards_canonical_and_narrow_reads_in_sql(callable $constrain): void
    {
        $query = $constrain(RawPost::query()->toBase()->from('posts'));
        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::CANONICAL, $plan?->route);
        $this->assertNull($plan->primaryKeyToken);
        $this->assertNull($this->planner->plan($query->select(['title'])));
    }

    public static function directRowGuards(): array
    {
        return [
            'unrelated key qualifier' => [fn($q) => $q->where('authors.id', 42)],
            'additional predicate' => [fn($q) => $q->where('id', 42)->where('published', true)],
            'limit greater than one' => [fn($q) => $q->where('id', 42)->limit(5)],
            'tag override' => [fn($q) => $q->where('id', 42)->tag('reports')],
            'TTL override' => [fn($q) => $q->where('id', 42)->ttl(60)],
            'conflicting soft delete filters' => [fn($q) => $q->where('id', 42)
                ->whereNull('posts.deleted_at')
                ->whereNotNull('posts.deleted_at')
                ->enableCachingForModel(Post::class, 'posts', 'id', 'int', 'deleted_at')],
        ];
    }

    public function test_group_limited_queries_do_not_publish_canonical_rows(): void
    {
        $query = RawPost::query()->toBase()->from('posts');
        $query->groupLimit = ['value' => 1, 'column' => 'author_id'];

        $plan = $this->planner->plan($query);

        $this->assertNull($plan);
    }

    public function test_narrow_primary_key_projection_leaves_soft_delete_filtering_to_sql(): void
    {
        $query = RawPost::query()->toBase()->from('posts')->where('id', 42)
            ->enableCachingForModel(Post::class, 'posts', 'id', 'int', 'deleted_at');
        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::DIRECT_PK, $plan?->route);
        $this->assertSame('with', $plan->softDeleteMode);
        $this->assertNull($this->planner->plan($query->select(['title'])));
    }

    public function test_soft_delete_predicate_with_unrelated_qualifier_rejects_direct_row_and_uses_native_sql(): void
    {
        $query = RawPost::query()->toBase()->from('posts')
            ->where('id', 42)
            ->whereNull('wrong.deleted_at')
            ->enableCachingForModel(Post::class, 'posts', 'id', 'int', 'deleted_at');

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::CANONICAL, $plan->route);
        $this->assertNull($plan->primaryKeyToken);
    }

    public function test_aliased_from_rejects_soft_delete_predicate_qualified_by_original_table(): void
    {
        $query = RawPost::query()->toBase()->from('posts as p')
            ->where('p.id', 42)
            ->whereNull('posts.deleted_at')
            ->enableCachingForModel(Post::class, 'posts', 'id', 'int', 'deleted_at');

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::CANONICAL, $plan->route);
        $this->assertNull($plan->primaryKeyToken);
    }

    public function test_root_qualified_soft_delete_predicate_uses_direct_row_route(): void
    {
        $query = RawPost::query()->toBase()->from('posts')
            ->where('id', 42)
            ->whereNull('posts.deleted_at')
            ->enableCachingForModel(Post::class, 'posts', 'id', 'int', 'deleted_at');

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::DIRECT_PK, $plan->route);
        $this->assertSame('default', $plan->softDeleteMode);
    }

    public function test_alias_qualified_soft_delete_predicate_uses_direct_row_route(): void
    {
        $query = RawPost::query()->toBase()->from('posts as p')
            ->where('p.id', 42)
            ->whereNull('p.deleted_at')
            ->enableCachingForModel(Post::class, 'posts', 'id', 'int', 'deleted_at');

        $plan = $this->planner->plan($query);

        $this->assertSame(QueryPlan::DIRECT_PK, $plan->route);
        $this->assertSame('default', $plan->softDeleteMode);
    }

    public function test_cross_table_union_uses_native_sql(): void
    {
        $query = RawPost::query()->toBase()
            ->from('posts')
            ->union(RawPost::query()->toBase()->from('comments'));

        $plan = $this->planner->plan($query);

        $this->assertNull($plan);
    }

    public function test_join_uses_native_sql(): void
    {
        $query = RawPost::query()->toBase()
            ->from('posts')
            ->join('comments', 'comments.post_id', '=', 'posts.id');

        $plan = $this->planner->plan($query);

        $this->assertNull($plan);
    }

    public function test_any_sql_join_uses_native_sql(): void
    {
        $query = RawPost::query()->toBase()
            ->from('posts')
            ->join('comments', 'comments.post_id', '=', 'posts.id')
            ->select('posts.*');

        $plan = $this->planner->plan($query);

        $this->assertNull($plan);
    }
}
