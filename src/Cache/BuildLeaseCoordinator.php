<?php

namespace NormCache\Cache;

use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\RedisStore;
use NormCache\Values\BuildLease;
use NormCache\Values\CacheConfig;
use NormCache\Values\CacheState;
use NormCache\Values\QueryPlan;
use NormCache\Values\TableIdentity;

final readonly class BuildLeaseCoordinator
{
    public function __construct(
        private CacheConfig $config,
        private CacheRuntime $runtime,
        private RedisStore $store,
        private CacheKeyBuilder $keys,
    ) {}

    public function claim(
        QueryPlan $plan,
        CacheState $state,
        string $namespace,
        string $queryHash,
    ): BuildLease {
        $buildingKey = match (true) {
            !$plan->isDirectPrimaryKey() => $this->keys->queryBuild(
                $plan->root,
                $state->version,
                $namespace,
                $queryHash,
            ),
            default => $this->keys->rowBuild(
                $plan->root,
                $state->generation,
                (string) $plan->primaryKeyToken,
            ),
        };

        return $this->acquire(
            $buildingKey,
            fn(string $token): string => $this->wakeKey($plan, $queryHash, $token),
        );
    }

    /** @param list<string> $readKeys */
    public function claimRepair(
        TableIdentity $root,
        string $generation,
        string $batchHash,
        array $readKeys = [],
    ): BuildLease {
        return $this->acquire(
            $this->keys->repairBuild($root, $generation, $batchHash),
            fn(string $token): string => $this->keys->repairWake(
                $root,
                $generation,
                $batchHash,
                $token,
            ),
            $readKeys,
        );
    }

    public function release(BuildLease $lease): void
    {
        if (!$lease->owner || $lease->token === null) {
            return;
        }

        try {
            $this->store->releaseBuilding(
                $lease->buildingKey,
                (string) $lease->wakeKey,
                $lease->token,
            );
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);
        }
    }

    /**
     * @param  callable(string): string  $wakeKey
     * @param  list<string>  $readKeys
     */
    private function acquire(string $buildingKey, callable $wakeKey, array $readKeys = []): BuildLease
    {
        $token = BuildLease::newToken();
        [$owner, $ownerToken, $prefetched] = $this->store->claimBuild(
            $buildingKey,
            $token,
            $this->config->buildingLockTtl,
            $readKeys,
        );

        return new BuildLease(
            $owner,
            $buildingKey,
            $ownerToken === null ? null : $wakeKey($ownerToken),
            $ownerToken,
            $prefetched,
        );
    }

    private function wakeKey(QueryPlan $plan, string $queryHash, string $token): string
    {
        return match (true) {
            !$plan->isDirectPrimaryKey() => $this->keys->wake(
                $plan->root,
                'q',
                $queryHash,
                $token,
            ),
            default => $this->keys->wake(
                $plan->root,
                'r',
                (string) $plan->primaryKeyToken,
                $token,
            ),
        };
    }
}
