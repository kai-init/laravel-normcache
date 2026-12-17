<?php

namespace NormCache;

use Illuminate\Contracts\Database\Query\Expression;
use Illuminate\Database\Connection;
use Illuminate\Database\MySqlConnection;
use Illuminate\Database\SQLiteConnection;
use NormCache\Cache\CacheRuntime;
use NormCache\Cache\PendingInvalidations;
use NormCache\Database\QueryBuilder;
use NormCache\Enums\MutationType;
use NormCache\Planning\MutationKeyExtractor;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\FailureReporter;
use NormCache\Support\QueryObserver;
use NormCache\Support\RedisStore;
use NormCache\Values\CacheConfig;
use NormCache\Values\PrimaryKeyMetadata;
use NormCache\Values\TableIdentity;

final class Invalidator
{
    public function __construct(
        private readonly CacheConfig $config,
        private readonly CacheRuntime $runtime,
        private readonly RedisStore $store,
        private readonly CacheKeyBuilder $keys,
        private readonly TableIdentityResolver $tables,
        private readonly MutationKeyExtractor $mutationKeys,
        private readonly QueryObserver $observer,
        private readonly FailureReporter $failures,
        private readonly PendingInvalidations $pending,
    ) {}

    /** @param array<string, mixed>|null $assigned */
    public function afterWrite(
        QueryBuilder $query,
        MutationType $mutation,
        bool $forceBroadInvalidation = false,
        ?array $assigned = null,
    ): void {
        if (!$this->config->enabled) {
            return;
        }

        try {
            $connection = $query->getConnection();
            $connectionName = (string) $connection->getName();
            $inPhysicalTx = $this->inPhysicalTransaction($connection);

            if (!$inPhysicalTx && $this->hasPending($connection)) {
                $this->reconcileOrphaned($connection);
            }

            $invalidating = $this->runtime->invalidating();
            if (!$inPhysicalTx && !$invalidating) {
                return;
            }

            $from = $query->from;
            $modelTable = $query->modelTable();
            if ($from instanceof Expression) {
                // Raw SQL skips identifier wrapping and prefixing.
                $raw = $from->getValue($query->getGrammar());
                $from = $modelTable !== null && $raw === $query->getGrammar()->wrapTable($modelTable)
                    ? $modelTable
                    : null;
            }

            $table = $this->tables->resolve($connection, $from);

            if ($mutation === MutationType::UPDATE && !empty($query->joins)
                && $connection instanceof MySqlConnection) {
                $this->invalidateJoinedUpdate($query, $table, $inPhysicalTx, $invalidating);

                return;
            }

            if ($table === null) {
                $this->applyOrQueueGlobal($connection, 'opaque_write', $inPhysicalTx, $invalidating);
                $this->failures->opaqueWriteGlobalInvalidation($connectionName);

                return;
            }

            $broad = $forceBroadInvalidation || ($connection instanceof SQLiteConnection
                && in_array($mutation, [MutationType::INSERT, MutationType::UPDATE], true)
                && $this->sqliteMayReplaceRows($connection, $table));
            $tokens = [];

            if ($mutation !== MutationType::INSERT && !$broad) {
                $primaryKey = $query->primaryKey();
                $extracted = $primaryKey !== null
                    && $primaryKey->family === PrimaryKeyMetadata::INTEGER
                    && ($modelTable === $from || $this->tables->resolve($connection, $modelTable)?->encoded === $table->encoded)
                    ? $this->mutationKeys->extractMutation($query, $primaryKey, $assigned)
                    : null;

                if (
                    $extracted === null
                    || count($extracted) > $this->config->maxPreciseInvalidationKeys
                ) {
                    $broad = true;
                } else {
                    $tokens = $extracted;
                }
            }

            $invalidations = [compact('table', 'broad', 'tokens')];
            if ($inPhysicalTx) {
                $this->queueInvalidation($table, $broad, $tokens, $connection, $invalidating);
                if ($mutation !== MutationType::TRUNCATE || !$invalidating) {
                    return;
                }
            }

            $this->applyMany($invalidations);
        } catch (\Throwable $exception) {
            $this->disableAfterInvalidationFailure();
            $this->failures->cacheUnavailable($exception);
        }
    }

    private function sqliteMayReplaceRows(SQLiteConnection $connection, TableIdentity $table): bool
    {
        // A UNIQUE constraint with ON CONFLICT REPLACE can delete a different row.
        $schema = str_replace('"', '""', $table->schema);
        $statement = $connection->getPdo()->prepare(
            "select sql from \"{$schema}\".sqlite_master where type = 'table' and name = ? collate nocase"
        );
        $statement->execute([$table->prefix . $table->table]);
        $sql = $statement->fetchColumn();

        return !is_string($sql) || preg_match('/\breplace\b/i', $sql) === 1;
    }

    private function invalidateJoinedUpdate(
        QueryBuilder $query,
        ?TableIdentity $root,
        bool $inPhysicalTx,
        bool $invalidating,
    ): void {
        $connection = $query->getConnection();
        $tables = $root === null ? [] : [$root->hash => $root];
        $opaque = $root === null;
        $joins = $query->joins;
        while ($joins !== []) {
            $join = array_pop($joins);
            $table = $this->tables->resolve($connection, $join->table);
            if ($table === null) {
                $opaque = true;
            } else {
                $tables[$table->hash] = $table;
            }
            array_push($joins, ...($join->joins ?? []));
        }

        if ($opaque) {
            $this->applyOrQueueGlobal($connection, 'joined_update', $inPhysicalTx, $invalidating);
        }

        $batch = [];
        foreach ($tables as $table) {
            if ($inPhysicalTx) {
                $this->queueInvalidation($table, true, [], $connection, $invalidating);
            } else {
                $batch[] = ['table' => $table, 'broad' => true, 'tokens' => []];
            }
        }
        $this->applyMany($batch);
    }

    public function commit(Connection $connection): void
    {
        if (!$this->hasPending($connection)) {
            return;
        }

        $id = spl_object_id($connection);
        $reason = $this->pending->global[$id] ?? null;
        unset($this->pending->global[$id]);
        $unconditional = isset($this->pending->unconditional[$id]);
        $batch = $this->pullInvalidations($id);

        if (!$unconditional) {
            // The cache may have been enabled on another worker while the transaction was open.
            $this->runtime->forgetEpoch();
            if (!$this->runtime->invalidating()) {
                return;
            }
        }

        if ($reason !== null) {
            $this->applyGlobal($reason);
        }

        $invalidations = [];

        foreach ($batch as $pending) {
            $invalidations[] = [
                'table' => $pending['table'],
                'broad' => $pending['broad'],
                'tokens' => array_keys($pending['tokens']),
            ];
        }

        $this->applyMany($invalidations);
    }

    public function committing(Connection $connection): void
    {
        if ($this->hasPending($connection)) {
            $this->pending->commitAttempts[spl_object_id($connection)] = true;
        }
    }

    public function rollback(Connection $connection): void
    {
        $id = spl_object_id($connection);
        if (isset($this->pending->commitAttempts[$id])) {
            $this->reconcileOrphaned($connection);

            return;
        }

        unset(
            $this->pending->tables[$id],
            $this->pending->global[$id],
            $this->pending->connections[$id],
            $this->pending->commitAttempts[$id],
            $this->pending->unconditional[$id],
        );
    }

    public function hasPending(Connection $connection): bool
    {
        return isset($this->pending->connections[spl_object_id($connection)]);
    }

    public function reconcileOrphaned(Connection $connection): bool
    {
        if (!$this->hasPending($connection)) {
            return true;
        }

        if ($this->inPhysicalTransaction($connection)) {
            return false;
        }

        $this->commit($connection);

        return true;
    }

    public function reconcileForRead(Connection $connection): bool
    {
        if ($this->pending->connections === []) {
            return true;
        }

        $scope = $this->tables->sourceScope($connection->getConfig());
        foreach ($this->pending->connections as $id => $origin) {
            if ($origin === $connection) {
                continue;
            }

            if (isset($this->pending->global[$id])
                || ($scope !== null && $this->tables->sourceScope($origin->getConfig()) === $scope)) {
                // A sibling may have committed without emitting its commit event.
                $this->reconcileOrphaned($origin);
            }
        }

        return $this->reconcileOrphaned($connection);
    }

    public function reconcileAllOrphaned(): void
    {
        foreach ($this->pending->connections as $connection) {
            $this->reconcileOrphaned($connection);
        }
    }

    public function inPhysicalTransaction(Connection $connection): bool
    {
        try {
            return $connection->getPdo()->inTransaction();
        } catch (\Throwable $exception) {
            $this->disableAfterInvalidationFailure();
            $this->failures->cacheUnavailable($exception);

            return true;
        }
    }

    /**
     * @param  list<array{table: TableIdentity, connection: Connection}>  $targets
     * @param  list<string>  $tokens
     */
    public function invalidateTables(array $targets, array $tokens = []): bool
    {
        if ($targets === [] || !$this->config->enabled) {
            return $targets === [];
        }

        $byConnection = [];
        foreach ($targets as $target) {
            $connection = $target['connection'];
            $table = $target['table'];
            $id = spl_object_id($connection);
            $byConnection[$id]['connection'] = $connection;
            $byConnection[$id]['tables'][$table->encoded] = $table;
        }

        $immediate = [];
        $success = true;
        $broad = $tokens === [];
        $invalidating = $this->runtime->invalidating();
        foreach ($byConnection as $group) {
            $connection = $group['connection'];
            $inPhysicalTx = $this->inPhysicalTransaction($connection);

            if (!$inPhysicalTx && $this->hasPending($connection)) {
                $this->reconcileOrphaned($connection);
            }

            if ($inPhysicalTx) {
                if ($connection->getEventDispatcher() === null) {
                    $success = false;

                    continue;
                }

                foreach ($group['tables'] as $table) {
                    $this->queueInvalidation($table, $broad, $tokens, $connection, $invalidating);
                }

                continue;
            }

            if ($invalidating) {
                foreach ($group['tables'] as $table) {
                    $immediate[$table->encoded] = compact('table', 'broad', 'tokens');
                }
            }
        }

        return $this->applyMany(array_values($immediate)) && $success;
    }

    /** @param list<string> $tokens */
    private function queueInvalidation(
        TableIdentity $table,
        bool $broad,
        array $tokens,
        Connection $connection,
        bool $invalidating,
    ): void {
        $id = $this->rememberPendingConnection($connection, $invalidating);
        $current = $this->pending->tables[$id][$table->hash] ?? null;
        $broad = $broad || ($current['broad'] ?? false);
        $tokenSet = $broad ? [] : ($current['tokens'] ?? []) + array_fill_keys($tokens, true);

        if (!$broad && count($tokenSet) > $this->config->maxPreciseInvalidationKeys) {
            $broad = true;
            $tokenSet = [];
        }

        $this->pending->tables[$id][$table->hash] = [
            'table' => $table,
            'broad' => $broad,
            'tokens' => $tokenSet,
        ];
    }

    /** @return list<array{table: TableIdentity, broad: bool, tokens: array<string, true>}> */
    private function pullInvalidations(int $id): array
    {
        $pending = array_values($this->pending->tables[$id] ?? []);
        unset(
            $this->pending->tables[$id],
            $this->pending->connections[$id],
            $this->pending->commitAttempts[$id],
            $this->pending->unconditional[$id],
        );

        return $pending;
    }

    private function applyOrQueueGlobal(
        Connection $connection,
        string $reason,
        bool $inPhysicalTx,
        bool $invalidating,
    ): void {
        if ($inPhysicalTx) {
            $id = $this->rememberPendingConnection($connection, $invalidating);
            $this->pending->global[$id] = 'transaction_' . $reason;

            return;
        }

        $this->applyGlobal($reason);
    }

    private function rememberPendingConnection(Connection $connection, bool $invalidating): int
    {
        $id = spl_object_id($connection);
        $this->pending->connections[$id] = $connection;
        if ($invalidating) {
            $this->pending->unconditional[$id] = true;
        }

        return $id;
    }

    private function applyGlobal(string $reason): bool
    {
        $this->runtime->forgetEpoch();

        try {
            $this->store->increment($this->keys->epoch());

            return true;
        } catch (\Throwable $exception) {
            $this->disableAfterInvalidationFailure();
            $this->failures->globalInvalidationFailed($exception, $reason);

            return false;
        }
    }

    /**
     * @param  list<array{table: TableIdentity, broad: bool, tokens: list<string>}>  $invalidations
     */
    private function applyMany(array $invalidations): bool
    {
        if ($invalidations === []) {
            return true;
        }

        $states = $affected = [];

        foreach ($invalidations as $invalidation) {
            $table = $invalidation['table'];
            $tokens = $invalidation['tokens'];
            $mode = $invalidation['broad'] ? 'generation' : ($tokens === [] ? 'version' : 'precise');
            $states[] = [
                'versionKey' => $this->keys->version($table),
                'generationKey' => $this->keys->generation($table),
                'mode' => $mode,
                'tokens' => $tokens,
                'rowPrefix' => $this->keys->tablePrefix($table) . ':r:g',
            ];
            $affected[] = ['table' => $table, 'mode' => $mode, 'token_count' => count($tokens)];
        }

        $this->observer->begin();

        try {
            $this->store->invalidateTableStates($states);

            foreach ($invalidations as $index => $invalidation) {
                $this->observer->invalidated(
                    $invalidation['table'],
                    $states[$index]['mode'],
                    $invalidation['tokens'],
                );
            }

            return true;
        } catch (\Throwable $exception) {
            $this->disableAfterInvalidationFailure();
            $this->failures->invalidationFailed($exception, $affected);

            return false;
        }
    }

    private function disableAfterInvalidationFailure(): void
    {
        $this->runtime->disable();

        try {
            $this->store->setRawForever($this->keys->disabled(), '1');
        } catch (\Throwable $exception) {
            $this->failures->invalidationDisableFailed($exception);
        }
    }
}
