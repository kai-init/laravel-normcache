<?php

namespace NormCache\Cache;

use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\RedisStore;
use NormCache\Values\CacheState;
use NormCache\Values\QueryPlan;

final readonly class CacheStateResolver
{
    public function __construct(
        private CacheRuntime $runtime,
        private RedisStore $store,
        private CacheKeyBuilder $keys,
    ) {}

    /** @return list<string> */
    public function pendingStateKeys(QueryPlan $plan, string $namespace): array
    {
        return array_values($this->stateKeys($plan, $this->tagKey($namespace), false));
    }

    /** @param ?array<string, ?string> $prefetched */
    public function resolve(
        QueryPlan $plan,
        string $namespace,
        string $queryHash,
        ?string $knownVersion = null,
        ?string $knownGeneration = null,
        ?array $prefetched = null,
    ): CacheState {
        $tagKey = $this->tagKey($namespace);
        if (
            $knownVersion !== null
            && $knownGeneration !== null
            && !$plan->isDirectPrimaryKey()
            && $tagKey === null
            && $prefetched === null
        ) {
            return new CacheState(
                $this->keys->queryEntry($plan->root, $namespace, $queryHash),
                $this->runtime->epoch(),
                $knownVersion,
                $knownGeneration,
                null,
                null,
            );
        }

        $keys = $this->stateKeys($plan, $tagKey, false);
        $pending = $keys;
        if ($knownVersion !== null) {
            unset($pending['version']);
        }
        if ($knownGeneration !== null) {
            unset($pending['generation']);
        }
        $values = $prefetched ?? $this->store->mget(array_values($pending));

        $version = $knownVersion ?? $values[$keys['version']] ?? '0';
        $generation = $knownGeneration ?? $values[$keys['generation']] ?? '0';
        $key = match (true) {
            $plan->isDirectPrimaryKey() => $this->keys->row($plan->root, $generation, (string) $plan->primaryKeyToken),
            default => $this->keys->queryEntry($plan->root, $namespace, $queryHash),
        };

        return new CacheState(
            $key,
            $this->runtime->epoch(),
            $version,
            $generation,
            $tagKey === null ? null : ($values[$tagKey] ?? '0'),
            $tagKey,
        );
    }

    /** @phpstan-impure */
    public function isCurrent(QueryPlan $plan, CacheState $expected): bool
    {
        return $this->isCurrentFrom($plan, $expected, $this->store->mget($this->validationKeys($plan, $expected)));
    }

    /** @return list<string> */
    public function validationKeys(QueryPlan $plan, CacheState $expected): array
    {
        return array_values($this->stateKeys($plan, $expected->tagKey, true));
    }

    /** @return array{0: list<string>, 1: list<string>} */
    public function validationPairs(
        QueryPlan $plan,
        CacheState $expected,
        bool $epoch = true,
        bool $tag = true,
    ): array {
        $keys = $versions = [];
        foreach ($this->stateKeys($plan, $tag ? $expected->tagKey : null, $epoch) as $kind => $key) {
            $keys[] = $key;
            $versions[] = (string) $expected->{$kind};
        }

        return [$keys, $versions];
    }

    /** @param array<string, ?string> $values */
    public function isCurrentFrom(QueryPlan $plan, CacheState $expected, array $values): bool
    {
        foreach ($this->stateKeys($plan, $expected->tagKey, true) as $kind => $key) {
            $version = $expected->{$kind};
            if (($values[$key] ?? '0') !== $version) {
                return false;
            }
        }

        return true;
    }

    /** @return array{version: string, generation: string, epoch?: string, tag?: string} */
    private function stateKeys(
        QueryPlan $plan,
        ?string $tagKey,
        bool $epoch,
    ): array {
        $keys = [
            'version' => $this->keys->version($plan->root),
            'generation' => $this->keys->generation($plan->root),
        ];
        if ($epoch) {
            $keys['epoch'] = $this->keys->epoch();
        }
        if ($tagKey !== null) {
            $keys['tag'] = $tagKey;
        }

        return $keys;
    }

    private function tagKey(string $namespace): ?string
    {
        return str_starts_with($namespace, 'g')
            ? $this->keys->tagVersion(substr($namespace, 1))
            : null;
    }
}
