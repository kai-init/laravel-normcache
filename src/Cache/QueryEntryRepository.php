<?php

namespace NormCache\Cache;

use Illuminate\Contracts\Container\Container;
use NormCache\Database\QueryBuilder;
use NormCache\Enums\ReadOutcome;
use NormCache\Payload\MembershipCodec;
use NormCache\Payload\RowCodec;
use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\CacheSerializer;
use NormCache\Support\RedisProtocol;
use NormCache\Support\RedisStore;
use NormCache\Values\BuildLease;
use NormCache\Values\CacheConfig;
use NormCache\Values\CacheRead;
use NormCache\Values\CacheState;
use NormCache\Values\QueryPlan;
use NormCache\Values\TableQueryReply;

final readonly class QueryEntryRepository
{
    private const MAX_OVERLAY_ROWS = 256;

    private const MAX_OVERLAY_BYTES = 32768;

    public function __construct(
        private CacheConfig $config,
        private CacheRuntime $runtime,
        private RedisStore $store,
        private CacheKeyBuilder $keys,
        private CacheStateResolver $states,
        private RowCodec $codec,
        private MembershipCodec $memberships,
        private CacheSerializer $serializer,
        private Container $container,
    ) {}

    public function read(
        QueryBuilder $query,
        QueryPlan $plan,
        string $namespace,
        QueryHashResolver $hash,
        bool $claim = false,
    ): ?CacheRead {
        $runtimeKeys = [];
        if ($this->runtime->needsRefresh() && $this->store->supportsAtomicMget()) {
            $runtimeKeys = [$this->keys->epoch(), $this->keys->disabled()];
        } elseif (!$this->runtime->readable()) {
            return null;
        }

        if ($plan->isDirectPrimaryKey()) {
            return $this->readDirect($plan, $namespace, $claim, $runtimeKeys);
        }

        $queryHash = $hash->value();
        $token = $claim ? BuildLease::newToken() : null;
        $reply = $this->store->fetchTableQuery(
            $this->keys->version($plan->root),
            $this->keys->generation($plan->root),
            $this->keys->tablePrefix($plan->root),
            $namespace,
            $queryHash,
            $token,
            $token === null ? 0 : $this->config->buildingLockTtl,
            includeRows: $plan->isCanonical() && $namespace === 'u',
            runtimeKeys: $runtimeKeys,
        );
        if ($runtimeKeys !== [] && !$this->rememberRuntime($reply, 7)) {
            return null;
        }
        $entry = RedisProtocol::decodeTableQuery($reply);
        $lease = $entry->kind === RedisProtocol::MISS && $entry->ownerToken !== null
            ? new BuildLease(
                $entry->isOwner,
                $this->keys->queryBuild($plan->root, $entry->version, $namespace, $queryHash),
                $this->keys->wake($plan->root, 'q', $queryHash, $entry->ownerToken),
                $entry->ownerToken,
            )
            : null;

        try {
            if ($plan->isCanonical() && $entry->kind !== RedisProtocol::MISS) {
                return $this->readCanonical($query, $plan, $namespace, $queryHash, $entry);
            }
            $state = $this->stateFromReply($plan, $namespace, $queryHash, $entry);
            if (!$this->runtime->readable($state->epoch)) {
                if ($lease !== null) {
                    $this->leases()->release($lease);
                }

                return null;
            }

            if ($entry->kind === RedisProtocol::MEMBERSHIP) {
                return $this->readScalar($state, (string) $entry->payload);
            }

            return new CacheRead($state, ReadOutcome::MISS, lease: $lease);
        } catch (\Throwable $exception) {
            if ($lease !== null) {
                $this->leases()->release($lease);
            }

            throw $exception;
        }
    }

    /** @param list<string> $runtimeKeys */
    private function readDirect(QueryPlan $plan, string $namespace, bool $claim, array $runtimeKeys): ?CacheRead
    {
        $pkToken = (string) $plan->primaryKeyToken;
        $token = $claim ? BuildLease::newToken() : null;
        $leaseTtl = $token === null ? 0 : $this->config->buildingLockTtl;
        $reply = $this->store->fetchRow(
            $this->keys->generation($plan->root),
            $this->keys->tablePrefix($plan->root),
            $pkToken,
            $token,
            $leaseTtl,
            $runtimeKeys,
        );
        if ($runtimeKeys !== [] && !$this->rememberRuntime($reply, 5)) {
            return null;
        }

        $generation = RedisProtocol::version($reply, 0);
        $raw = RedisProtocol::value($reply, 1);
        $version = !is_string($raw) && is_string($reply[2] ?? null) ? $reply[2] : null;
        $ownerToken = !is_string($raw) && is_string($reply[4] ?? null) && $reply[4] !== ''
            ? $reply[4]
            : null;
        $lease = $ownerToken !== null
            ? new BuildLease(
                ((int) ($reply[3] ?? 0)) === 1,
                $this->keys->rowBuild($plan->root, $generation, $pkToken),
                $this->keys->wake($plan->root, 'r', $pkToken, $ownerToken),
                $ownerToken,
            )
            : null;
        $epoch = $this->runtime->readableEpoch();
        if ($epoch === null) {
            if ($lease !== null) {
                $this->leases()->release($lease);
            }

            return null;
        }

        $rowKey = $this->keys->row($plan->root, $generation, $pkToken);
        $row = is_string($raw) ? $this->codec->decode($raw, $epoch, $plan->primaryKey, $pkToken) : null;
        if ($row === null && is_string($raw)) {
            $payloadEpoch = $this->codec->epoch($raw);
            if ($payloadEpoch !== null) {
                $refreshed = $this->refreshIfNewerEpoch($payloadEpoch, $epoch);
                if ($refreshed === null) {
                    return null;
                }
                if ($refreshed !== $epoch) {
                    $epoch = $refreshed;
                    $row = $this->codec->decode($raw, $epoch, $plan->primaryKey, $pkToken);
                }
            }
        }
        $reason = $row === false ? 'corrupt_payload' : null;
        $row = $row ?: null;
        if ($row !== null && $plan->softDeleteMode !== null && $plan->deletedAtColumn !== null
            && !property_exists($row, $plan->deletedAtColumn)) {
            $row = null;
            $reason = 'corrupt_payload';
        }
        if ($row === null) {
            $state = $version !== null
                ? new CacheState($rowKey, $epoch, $version, $generation, null, null)
                : $this->states->resolve($plan, $namespace, '');

            if ($version === null && !$this->runtime->readable()) {
                return null;
            }

            return new CacheRead($state, ReadOutcome::MISS, reason: $reason, lease: $lease);
        }

        $visible = $plan->softDeleteMode === null || $plan->deletedAtColumn === null
            || match ($plan->softDeleteMode) {
                'default' => $row->{$plan->deletedAtColumn} === null,
                'only' => $row->{$plan->deletedAtColumn} !== null,
                default => true,
            };

        return new CacheRead(
            new CacheState(
                $rowKey,
                $epoch,
                '0',
                $generation,
                null,
                null,
            ),
            ReadOutcome::HIT,
            $visible ? [$row] : [],
        );
    }

    /** @param array<int, mixed> $reply */
    private function rememberRuntime(array $reply, int $offset): bool
    {
        $disabled = RedisProtocol::value($reply, $offset + 1) === 1;
        $this->runtime->rememberState(RedisProtocol::version($reply, $offset), $disabled);

        return !$disabled;
    }

    private function stateFromReply(
        QueryPlan $plan,
        string $namespace,
        string $queryHash,
        TableQueryReply $entry,
    ): CacheState {
        return $this->states->resolve($plan, $namespace, $queryHash, $entry->version, $entry->generation);
    }

    private function readCanonical(
        QueryBuilder $query,
        QueryPlan $plan,
        string $namespace,
        string $queryHash,
        TableQueryReply $entry,
    ): ?CacheRead {
        $membership = $this->memberships->decode((string) $entry->payload);
        if (!$membership->valid) {
            $state = $this->stateFromReply($plan, $namespace, $queryHash, $entry);

            return !$this->runtime->readable($state->epoch)
                ? null
                : new CacheRead($state, ReadOutcome::MISS, reason: 'corrupt_payload');
        }

        $epoch = $this->runtime->readableEpoch();
        if ($epoch === null) {
            return null;
        }

        $epoch = $this->refreshIfNewerEpoch((string) $membership->epoch, $epoch);
        if ($epoch === null) {
            return null;
        }

        $generation = $entry->generation ?? '0';
        $staleEnvelope = $membership->epoch !== $epoch || $membership->generation !== $generation;
        if ($entry->kind === RedisProtocol::OVERLAY && !$staleEnvelope && $membership->tagVersion === null) {
            $rows = $this->decodeOverlay($entry->rows[0] ?? null, $membership->ids, $plan);
            if ($rows !== null) {
                $state = $this->stateFromReply($plan, $namespace, $queryHash, $entry);
                if (!$this->runtime->readable($state->epoch)) {
                    return null;
                }

                return $membership->epoch === $state->epoch
                    ? new CacheRead($state, ReadOutcome::HIT, $rows)
                    : new CacheRead($state, ReadOutcome::MISS);
            }
        }

        $prefix = null;
        if ($entry->rows === null || $entry->kind === RedisProtocol::OVERLAY) {
            if ($namespace === 'u' && ($membership->epoch !== $epoch || $membership->generation !== $generation)) {
                $state = $this->states->resolve($plan, $namespace, $queryHash);

                return !$this->runtime->readable($state->epoch) ? null : new CacheRead($state, ReadOutcome::MISS);
            }

            $prefix = $this->keys->rowPrefix($plan->root, $generation);
            $fetched = $this->store->mget([
                ...RowRepairer::rowKeys($membership->ids, $prefix),
                ...$this->states->pendingStateKeys($plan, $namespace),
            ]);
            $state = $this->states->resolve($plan, $namespace, $queryHash, prefetched: $fetched);
        } else {
            $fetched = $entry->rows;
            $state = $this->stateFromReply($plan, $namespace, $queryHash, $entry);
        }

        if (!$this->runtime->readable($state->epoch)) {
            return null;
        }
        if (
            $state->version !== $entry->version
            || $state->generation !== $generation
            || $membership->epoch !== $state->epoch
            || $membership->generation !== $state->generation
            || $membership->tagVersion !== $state->tag
        ) {
            return new CacheRead($state, ReadOutcome::MISS);
        }

        [$rows, $missing, $corrupt] = RowRepairer::decode(
            $this->codec,
            $plan,
            $state,
            $membership->ids,
            $prefix,
            $fetched,
        );
        if ($missing === []) {
            return new CacheRead($state, ReadOutcome::HIT, array_values($rows));
        }

        $read = $this->container->make(RowRepairer::class)->assemble($query, $plan, $state, $rows, $missing, $corrupt);

        return $this->runtime->readable() ? $read : null;
    }

    /**
     * @param  list<string>  $ids
     * @return list<\stdClass>|null
     */
    private function decodeOverlay(mixed $payload, array $ids, QueryPlan $plan): ?array
    {
        $attributes = is_string($payload) ? $this->serializer->decode($payload) : null;
        if (!is_array($attributes) || count($attributes) !== count($ids)) {
            return null;
        }

        $rows = [];
        foreach ($ids as $index => $token) {
            $row = $attributes[$index] ?? null;
            if (!is_array($row) || !$plan->primaryKey->matchesToken($row[$plan->primaryKey->column] ?? null, $token)) {
                return null;
            }
            $rows[] = (object) $row;
        }

        return $rows;
    }

    private function readScalar(CacheState $state, string $payload): ?CacheRead
    {
        $result = $this->serializer->decode($payload);
        if (!is_array($result) || !is_string($result[0] ?? null)
            || !is_array($result[2] ?? null) || !$this->isNumericAggregate($result[2])) {
            return new CacheRead($state, ReadOutcome::MISS, reason: 'corrupt_payload');
        }
        $epoch = $this->refreshIfNewerEpoch($result[0], $state->epoch);
        if ($epoch === null) {
            return null;
        }
        if ($epoch !== $state->epoch) {
            $state = new CacheState($state->key, $epoch, $state->version, $state->generation, $state->tag, $state->tagKey);
        }
        if ($result[0] !== $state->epoch || ($result[1] ?? null) !== $state->tag) {
            return new CacheRead($state, ReadOutcome::MISS);
        }

        return new CacheRead($state, ReadOutcome::HIT, [(object) $result[2]]);
    }

    private function refreshIfNewerEpoch(string $candidate, string $current): ?string
    {
        if (!ctype_digit($candidate) || !ctype_digit($current) || (int) $candidate <= (int) $current) {
            return $current;
        }

        $this->runtime->forgetEpoch();

        return $this->runtime->readableEpoch();
    }

    private function isNumericAggregate(array $attributes): bool
    {
        if (count($attributes) !== 1 || strtolower((string) array_key_first($attributes)) !== 'aggregate') {
            return false;
        }

        $value = reset($attributes);

        return $value === null || is_numeric($value);
    }

    /** @param array<int, mixed> $rows
     * @param  array<string, true>  $reusedTokens
     */
    public function publish(
        QueryBuilder $query,
        QueryPlan $plan,
        CacheState $state,
        array $rows,
        BuildLease $lease,
        array $reusedTokens = [],
        bool $twoPhase = false,
    ): bool {
        if (!$this->runtime->readable($state->epoch)) {
            $this->leases()->release($lease);

            return false;
        }

        $direct = $plan->isDirectPrimaryKey();
        $entry = null;
        $overlay = '';
        if ($plan->isScalar()) {
            $row = $rows[0] ?? null;
            if (count($rows) !== 1 || !$row instanceof \stdClass || !$this->isNumericAggregate((array) $row)) {
                $this->leases()->release($lease);

                return false;
            }

            $rowKeys = $rowPayloads = [];
            $entry = $this->serializer->encode([$state->epoch, $state->tag, (array) $row]);
        } else {
            $encoded = $this->container->make(RowRepairer::class)->encode($plan, $state, $rows, $reusedTokens);
            if ($encoded === null || ($direct && $encoded['ids'] !== [$plan->primaryKeyToken])) {
                $this->leases()->release($lease);

                return $twoPhase && $this->states->isCurrent($plan, $state);
            }

            $rowKeys = $encoded['rowKeys'];
            $rowPayloads = $encoded['rowPayloads'];
            if (!$direct) {
                $entry = $this->memberships->encode($state->epoch, $state->generation, $encoded['ids'], $state->tag);
                // Smaller memberships already fetch their rows in one Redis call.
                if ($state->tagKey === null && strlen($entry) > RedisProtocol::INLINE_MEMBERSHIP_BYTES && count($rows) <= self::MAX_OVERLAY_ROWS) {
                    $payload = $this->serializer->encode(array_map(static fn($row) => (array) $row, $rows));
                    if (strlen($payload) <= self::MAX_OVERLAY_BYTES) {
                        $overlay = $payload;
                    }
                }
            }
        }

        $atomic = $this->store->supportsAtomicMget();
        [$versionKeys, $expectedVersions] = $this->states->validationPairs(
            $plan,
            $state,
            epoch: $atomic,
            tag: $atomic && !$direct,
        );

        return $this->store->publishVersionedEntries(
            entryKeys: $rowKeys,
            entryPayloads: $rowPayloads,
            ttl: $this->config->rowTtl,
            versionKeys: $versionKeys,
            expectedVersions: $expectedVersions,
            buildingKey: $lease->buildingKey,
            wakeKey: (string) $lease->wakeKey,
            token: (string) $lease->token,
            membershipKey: $entry === null ? null : $state->key,
            membershipPayload: $entry,
            overlay: $overlay,
            membershipTtl: $query->configuredTtl() ?? $this->config->queryTtl,
        );
    }

    private function leases(): BuildLeaseCoordinator
    {
        return $this->container->make(BuildLeaseCoordinator::class);
    }
}
