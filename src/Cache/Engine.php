<?php

namespace NormCache\Cache;

use Illuminate\Contracts\Container\Container;
use NormCache\Database\QueryBuilder;
use NormCache\Database\QueryStatement;
use NormCache\Enums\ReadOutcome;
use NormCache\Invalidator;
use NormCache\Planning\QueryPlanner;
use NormCache\Support\QueryIdentity;
use NormCache\Support\QueryObserver;
use NormCache\Support\RedisStore;
use NormCache\Values\CacheConfig;
use NormCache\Values\QueryPlan;

final readonly class Engine
{
    public function __construct(
        private CacheConfig $config,
        private CacheRuntime $runtime,
        private RedisStore $store,
        private QueryPlanner $planner,
        private QueryIdentity $identity,
        private QueryObserver $observer,
        private CacheStateResolver $states,
        private QueryEntryRepository $entries,
        private Container $container,
        private Invalidator $invalidator,
    ) {}

    /**
     * @param  callable(): array  $database
     * @param  callable(): array  $primaryDatabase
     */
    public function select(
        QueryBuilder $query,
        QueryStatement $statement,
        callable $database,
        callable $primaryDatabase,
    ): array {
        $connection = $query->getConnection();
        if (!$this->invalidator->reconcileForRead($connection)) {
            $this->observer->begin();

            return $this->bypass($query, 'transaction_active', $statement, $primaryDatabase);
        }
        if (!$this->runtime->locallyReadable()) {
            return $database();
        }

        $this->observer->begin();
        $plan = $this->planner->plan($query);
        if ($plan === null) {
            return $this->bypass($query, 'unsupported_query_shape', $statement, $database);
        }

        $namespace = $this->identity->namespace($query->configuredTag());
        $hash = new QueryHashResolver(fn(): string => $this->identity->hash(
            route: $plan->route,
            rootHash: $plan->root->hash,
            sql: $statement->sql(),
            bindings: $statement->preparedBindings($connection),
            namespace: $namespace,
        ));

        try {
            $cached = $this->entries->read($query, $plan, $namespace, $hash, claim: true);
            if ($cached?->served()) {
                if ($this->observer->observing()) {
                    $this->observer->read($cached->outcome, $query, $plan, $hash->value(), $statement, $cached->reason);
                }

                return $cached->rows;
            }
        } catch (\InvalidArgumentException) {
            return $this->bypass($query, 'unsupported_query_shape', $statement, $database, $plan);
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);

            return $database();
        }

        if ($cached === null) {
            return $database();
        }

        try {
            $queryHash = $plan->isDirectPrimaryKey() && !$this->observer->observing() ? '' : $hash->value();
            $lease = $cached->lease ?? $this->container->make(BuildLeaseCoordinator::class)->claim($plan, $cached->state, $namespace, $queryHash);
        } catch (\Throwable $exception) {
            if ($cached->lease !== null) {
                $this->container->make(BuildLeaseCoordinator::class)->release($cached->lease);
            }
            $this->runtime->fail($exception);

            return $database();
        }

        if (!$lease->owner) {
            try {
                if ($lease->wakeKey !== null) {
                    $this->store->brpop($lease->wakeKey, $this->config->stampedeWaitMs / 1000);
                    $retry = $this->entries->read($query, $plan, $namespace, $hash);
                    if ($retry?->served()) {
                        $this->observer->read($retry->outcome, $query, $plan, $queryHash, $statement, $retry->reason);

                        return $retry->rows;
                    }
                }
            } catch (\Throwable $exception) {
                $this->runtime->fail($exception);

                return $database();
            }

            $this->observer->read(ReadOutcome::MISS, $query, $plan, $queryHash, $statement, $cached->reason);

            return $primaryDatabase();
        }

        $this->observer->read(ReadOutcome::MISS, $query, $plan, $queryHash, $statement, $cached->reason);

        $rows = null;
        $reused = [];
        $leaseSettled = false;
        $twoPhase = $plan->isCanonical() && $cached->reason === null && $query->limit !== 1;
        try {
            if ($twoPhase) {
                $loaded = $this->container->make(RowRepairer::class)->loadCanonical($query, $plan, $cached->state);
                $rows = $loaded?->rows;
                $reused = $loaded->reusedTokens ?? [];
            } else {
                $rows = $primaryDatabase();
            }

            if ($rows !== null) {
                try {
                    if (
                        $this->store->supportsAtomicMget()
                        || $cached->state->tagKey === null
                        || $this->states->resolve($plan, $namespace, $queryHash)->equals($cached->state)
                    ) {
                        // A returned publish settles the lease (locally or atomically in Lua).
                        $published = $this->entries->publish($query, $plan, $cached->state, $rows, $lease, $reused, $twoPhase);
                        $leaseSettled = true;
                        if (!$published && $twoPhase) {
                            $rows = null;
                        }
                    } elseif ($twoPhase) {
                        $rows = null;
                    }
                } catch (\Throwable $exception) {
                    $this->runtime->fail($exception);
                    if ($twoPhase) {
                        $rows = null;
                    }
                }
            }
        } finally {
            if (!$leaseSettled) {
                $this->container->make(BuildLeaseCoordinator::class)->release($lease);
            }
        }

        return $rows ?? $primaryDatabase();
    }

    private function bypass(
        QueryBuilder $query,
        string $reason,
        QueryStatement $statement,
        callable $database,
        ?QueryPlan $plan = null,
    ): array {
        $this->observer->bypass($query, $reason, $statement, $plan);

        return $database();
    }
}
