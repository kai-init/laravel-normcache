<?php

namespace NormCache\Tests\Integration\Cache\Read;

use Illuminate\Support\Facades\DB;
use NormCache\Cache\CacheRuntime;
use NormCache\Cache\CacheStateResolver;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Tests\TestCase;
use NormCache\Values\PrimaryKeyMetadata;
use NormCache\Values\QueryPlan;
use NormCache\Values\TableIdentity;
use PHPUnit\Framework\Attributes\DataProvider;

final class CacheStateResolverTest extends TestCase
{
    #[DataProvider('tableStateChanges')]
    public function test_changed_table_state_invalidates_the_previous_state(string $counter): void
    {
        $resolver = $this->app->make(CacheStateResolver::class);
        $plan = $this->canonicalPlan();
        $state = $resolver->resolve($plan, 'n', 'hash');
        $this->assertTrue($resolver->isCurrent($plan, $state));

        $key = match ($counter) {
            'version' => $this->cacheKeys()->version($plan->root),
            'generation' => $this->cacheKeys()->generation($plan->root),
        };
        $this->cacheStore()->increment($key);

        $this->assertFalse($resolver->isCurrent($plan, $state));
        $this->assertFalse($state->equals($resolver->resolve($plan, 'n', 'hash')));
    }

    public static function tableStateChanges(): array
    {
        return ['version' => ['version'], 'generation' => ['generation']];
    }

    public function test_the_next_scope_resolves_an_external_epoch_flush(): void
    {
        $resolver = $this->app->make(CacheStateResolver::class);
        $plan = $this->canonicalPlan();

        $state = $resolver->resolve($plan, 'n', 'hash');
        $this->assertTrue($state->equals($resolver->resolve($plan, 'n', 'hash')));

        $this->cacheStore()->increment($this->cacheKeys()->epoch());
        $this->app->forgetScopedInstances();
        $resolver = $this->app->make(CacheStateResolver::class);

        $this->assertFalse($state->equals($resolver->resolve($plan, 'n', 'hash')));
    }

    public function test_known_version_warm_reads_match_the_generic_state(): void
    {
        $resolver = $this->app->make(CacheStateResolver::class);
        $this->app->make(CacheRuntime::class)->epoch();
        $plan = $this->canonicalPlan();

        $warm = $resolver->resolve($plan, 'n', 'hash', knownVersion: '4', knownGeneration: '7');
        $generic = $resolver->resolve($plan, 'n', 'hash', knownVersion: '4', knownGeneration: '7', prefetched: []);

        $this->assertTrue($warm->equals($generic));
    }

    private function canonicalPlan(): QueryPlan
    {
        $root = $this->table('posts');

        return QueryPlan::canonical(
            $root,
            new PrimaryKeyMetadata('id', PrimaryKeyMetadata::INTEGER),
        );
    }

    private function table(string $name): TableIdentity
    {
        $table = $this->app->make(TableIdentityResolver::class)
            ->resolve(DB::connection(), $name);
        $this->assertNotNull($table);

        return $table;
    }
}
