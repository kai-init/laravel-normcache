<?php

namespace NormCache\Cache;

use NormCache\Database\QueryBuilder;
use NormCache\Enums\ReadOutcome;
use NormCache\Payload\RowCodec;
use NormCache\Planning\QueryPlanner;
use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\FailureReporter;
use NormCache\Support\RedisStore;
use NormCache\Values\CacheConfig;
use NormCache\Values\CacheRead;
use NormCache\Values\CacheState;
use NormCache\Values\LoadedCanonical;
use NormCache\Values\QueryPlan;
use NormCache\Values\RowRepair;
use NormCache\Values\TableIdentity;

final readonly class RowRepairer
{
    private const REPAIR_PREFETCH_LIMIT = 100;

    private const INTEGER_BATCH_SIZE = 5000;

    private const BOUND_BATCH_SIZE = 900;

    public function __construct(
        private CacheConfig $config,
        private CacheRuntime $runtime,
        private RedisStore $store,
        private CacheKeyBuilder $keys,
        private RowCodec $codec,
        private CacheStateResolver $states,
        private BuildLeaseCoordinator $leases,
        private FailureReporter $failures,
    ) {}

    /**
     * @param  list<string>  $tokens
     * @return list<string>
     */
    public static function rowKeys(array $tokens, string $prefix): array
    {
        $keys = [];
        foreach ($tokens as $token) {
            $keys[$token] = $prefix . $token;
        }

        return array_values($keys);
    }

    /**
     * @param  list<string>  $tokens
     * @param  array<int|string, string|false|null>  $fetched
     * @return array{array<int, \stdClass>, array<int, string>, bool}
     */
    public static function decode(
        RowCodec $codec,
        QueryPlan $plan,
        CacheState $state,
        array $tokens,
        ?string $prefix,
        array $fetched,
        ?string $requiredColumn = null,
    ): array {
        $rows = $missing = [];
        $corrupt = false;
        foreach ($tokens as $index => $token) {
            $payload = $fetched[$prefix === null ? $index : $prefix . $token] ?? null;
            $row = is_string($payload) ? $codec->decode($payload, $state->epoch, $plan->primaryKey, $token) : null;
            if (!$row || ($requiredColumn !== null && !property_exists($row, $requiredColumn))) {
                $missing[$index] = $token;
                $corrupt = $corrupt || is_string($payload);
            } else {
                $rows[$index] = $row;
            }
        }

        return [$rows, $missing, $corrupt];
    }

    public function loadCanonical(QueryBuilder $query, QueryPlan $plan, CacheState $state): ?LoadedCanonical
    {
        if (!$this->runtime->readable($state->epoch)) {
            return null;
        }

        $known = app(QueryPlanner::class)->knownPrimaryKeys($query, $plan);
        $tokens = $known['tokens'] ?? [];
        if ($known === null) {
            $idsQuery = $query->clone()->select($plan->primaryKey->column);
            $ids = $query->getConnection()->selectFromWriteConnection($idsQuery->toSql(), $idsQuery->getBindings());
            foreach ($ids as $id) {
                $token = $plan->primaryKey->token($id->{$plan->primaryKey->column});
                if ($token === null) {
                    return null;
                }
                $tokens[] = $token;
            }
        }

        $column = $known === null ? null : $query->deletedAtColumn();
        try {
            $atomic = $this->store->supportsAtomicMget();
            $cached = $this->readCached($plan, $state, $tokens, $atomic, $column);
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);

            return null;
        }
        if ($cached === null || !$this->runtime->readable($state->epoch)) {
            return null;
        }
        [$rows, $missing] = $cached;

        $reused = [];
        foreach (array_keys($rows) as $index) {
            $reused[$tokens[$index]] = true;
        }
        if ($missing !== []) {
            $loaded = $this->fetchDatabaseRows($query, $plan, $missing, $known !== null);
            if ($loaded === null) {
                return null;
            }
            $rows = $this->mergeRows($rows, $missing, $loaded);
        }

        if ($column !== null) {
            foreach ($rows as $index => $row) {
                if (!property_exists($row, $column)) {
                    return null;
                }
                $deleted = $row->{$column} !== null;
                if (($known['softDeleteMode'] === 'default' && $deleted) || ($known['softDeleteMode'] === 'only' && !$deleted)) {
                    unset($rows[$index]);
                }
            }
        }

        if ($atomic) {
            return new LoadedCanonical(array_values($rows), $reused);
        }

        try {
            return $this->states->isCurrent($plan, $state)
                ? new LoadedCanonical(array_values($rows), $reused)
                : null;
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);

            return null;
        }
    }

    /** @param array<int, \stdClass> $rows
     * @param  array<int, string>  $missing
     */
    public function assemble(
        QueryBuilder $query,
        QueryPlan $plan,
        CacheState $state,
        array $rows,
        array $missing,
        bool $corrupt,
    ): CacheRead {
        $repair = $this->repair($query, $plan, $state, array_values($missing));
        if ($repair === null) {
            return new CacheRead($state, ReadOutcome::MISS, [], $corrupt ? 'corrupt_payload' : 'row_repair_failed');
        }

        return new CacheRead(
            $state,
            $repair->outcome,
            $this->mergeRows($rows, $missing, $repair->rows),
            $corrupt ? 'corrupt_payload' : ($repair->outcome === ReadOutcome::REPAIRED ? 'row_repair' : null),
        );
    }

    /** @param list<string> $tokens */
    public function repair(QueryBuilder $query, QueryPlan $plan, CacheState $state, array $tokens): ?RowRepair
    {
        if (!$this->runtime->readable($state->epoch)) {
            return null;
        }

        $tokens = array_values(array_unique($tokens));
        sort($tokens, SORT_STRING);
        $atomic = $this->store->supportsAtomicMget();
        $readKeys = $atomic && count($tokens) <= self::REPAIR_PREFETCH_LIMIT
            ? [...self::rowKeys($tokens, $this->keys->rowPrefix($plan->root, $state->generation)), ...$this->states->validationKeys($plan, $state)]
            : [];
        $lease = $this->leases->claimRepair(
            $plan->root,
            $state->generation,
            hash('xxh128', TableIdentity::encodeFields($tokens)),
            $readKeys,
        );
        $leaseSettled = !$lease->owner;
        try {
            if (!$lease->owner && $lease->wakeKey !== null) {
                $this->store->brpop($lease->wakeKey, $this->config->stampedeWaitMs / 1000);
            }
            // The missing-row decision predates this lease, so owners also recheck.
            $cached = $this->readCached($plan, $state, $tokens, $atomic, prefetched: $lease->prefetched);
            if ($cached === null || !$this->runtime->readable($state->epoch)) {
                return null;
            }
            [$rows, $missing] = $cached;
            if ($missing === []) {
                return ($atomic || ($this->states->isCurrent($plan, $state) && $this->runtime->readable($state->epoch)))
                    ? new RowRepair(array_combine($tokens, $rows), ReadOutcome::HIT)
                    : null;
            }
            if (!$lease->owner) {
                return null;
            }

            try {
                $loaded = $this->fetchDatabaseRows($query, $plan, $missing);
            } catch (\Throwable $exception) {
                $this->failures->repairUnreachable($exception, $plan->root, count($missing));

                return null;
            }
            if ($loaded === null || (!$atomic && !$this->states->isCurrent($plan, $state))
                || !$this->runtime->readable($state->epoch)) {
                return null;
            }
            $encoded = $this->encode($plan, $state, array_values($loaded));
            if ($encoded === null) {
                return null;
            }

            [$versionKeys, $expectedVersions] = $this->states->validationPairs($plan, $state, epoch: $atomic, tag: $atomic);
            $published = $this->store->publishVersionedEntries(
                entryKeys: $encoded['rowKeys'],
                entryPayloads: $encoded['rowPayloads'],
                ttl: $this->config->rowTtl,
                versionKeys: $versionKeys,
                expectedVersions: $expectedVersions,
                buildingKey: $lease->buildingKey,
                wakeKey: (string) $lease->wakeKey,
                token: (string) $lease->token,
            );
            $leaseSettled = true;
            if (!$published || (!$atomic && !$this->states->isCurrent($plan, $state))
                || !$this->runtime->readable($state->epoch)) {
                return null;
            }

            return new RowRepair(array_combine($tokens, $this->mergeRows($rows, $missing, $loaded)), ReadOutcome::REPAIRED);
        } finally {
            if (!$leaseSettled) {
                $this->leases->release($lease);
            }
        }
    }

    /**
     * @param  array<int, mixed>  $rows
     * @param  array<string, true>  $reusedTokens
     * @return array{ids: list<string>, rowKeys: list<string>, rowPayloads: list<string>}|null
     */
    public function encode(QueryPlan $plan, CacheState $state, array $rows, array $reusedTokens = []): ?array
    {
        $ids = $keys = $payloads = $seen = [];
        $prefix = $this->keys->rowPrefix($plan->root, $state->generation);
        foreach ($rows as $row) {
            if (!$row instanceof \stdClass || !property_exists($row, $plan->primaryKey->column)) {
                return null;
            }
            $token = $plan->primaryKey->token($row->{$plan->primaryKey->column});
            if ($token === null) {
                return null;
            }
            $ids[] = $token;
            if (isset($seen[$token])) {
                if ((array) $seen[$token] !== (array) $row) {
                    return null;
                }

                continue;
            }
            $seen[$token] = $row;
            if (!isset($reusedTokens[$token])) {
                $payload = $this->codec->encode($row, $state->epoch);
                if ($payload === null) {
                    return null;
                }
                $keys[] = $prefix . $token;
                $payloads[] = $payload;
            }
        }

        return ['ids' => $ids, 'rowKeys' => $keys, 'rowPayloads' => $payloads];
    }

    /**
     * @param  list<string>  $tokens
     * @param  ?array<string, ?string>  $prefetched
     * @return array{array<int, \stdClass>, array<int, string>}|null
     */
    private function readCached(
        QueryPlan $plan,
        CacheState $state,
        array $tokens,
        bool $atomic,
        ?string $requiredColumn = null,
        ?array $prefetched = null,
    ): ?array {
        $prefix = $this->keys->rowPrefix($plan->root, $state->generation);
        $fetched = $prefetched ?? $this->store->mget([
            ...self::rowKeys($tokens, $prefix),
            ...($atomic ? $this->states->validationKeys($plan, $state) : []),
        ]);
        if ($atomic && !$this->states->isCurrentFrom($plan, $state, $fetched)) {
            return null;
        }
        [$rows, $missing] = self::decode($this->codec, $plan, $state, $tokens, $prefix, $fetched, $requiredColumn);

        return [$rows, $missing];
    }

    /**
     * @param  array<int, \stdClass>  $rows
     * @param  array<int, string>  $missing
     * @param  array<string, \stdClass>  $loaded
     * @return list<\stdClass>
     */
    private function mergeRows(array $rows, array $missing, array $loaded): array
    {
        // Cached rows and misses partition the membership's original positions.
        $merged = [];
        $size = count($rows) + count($missing);
        for ($index = 0; $index < $size; $index++) {
            $row = $rows[$index] ?? $loaded[$missing[$index]] ?? null;
            if ($row !== null) {
                $merged[] = $row;
            }
        }

        return $merged;
    }

    /** @param array<int, string> $tokens
     * @return array<string, \stdClass>|null
     */
    private function fetchDatabaseRows(QueryBuilder $query, QueryPlan $plan, array $tokens, bool $allowMissing = false): ?array
    {
        $values = [];
        $nativeIntegersOnly = true;
        foreach (array_unique($tokens) as $token) {
            $value = $plan->primaryKey->valueFromToken($token);
            if ($value === null) {
                return null;
            }
            $values[] = $value;
            $nativeIntegersOnly = $nativeIntegersOnly && is_int($value);
        }

        $rows = [];
        foreach (array_chunk($values, $nativeIntegersOnly ? self::INTEGER_BATCH_SIZE : self::BOUND_BATCH_SIZE) as $batch) {
            $builder = $query->getConnection()->query()->from($plan->root->qualifiedTable());
            if ($nativeIntegersOnly) {
                $builder->whereIntegerInRaw($plan->primaryKey->column, $batch);
            } else {
                $builder->whereIn($plan->primaryKey->column, $batch);
            }
            foreach ($builder->useWritePdo()->get() as $row) {
                if (!property_exists($row, $plan->primaryKey->column)) {
                    return null;
                }
                $token = $plan->primaryKey->token($row->{$plan->primaryKey->column});
                if ($token === null || isset($rows[$token])) {
                    return null;
                }
                $rows[$token] = $row;
            }
        }

        return $allowMissing || array_diff($tokens, array_keys($rows)) === [] ? $rows : null;
    }
}
