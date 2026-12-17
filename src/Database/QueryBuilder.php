<?php

namespace NormCache\Database;

use Illuminate\Database\Connection;
use Illuminate\Database\Query\Builder;
use NormCache\Cache\CacheRuntime;
use NormCache\Cache\Engine;
use NormCache\Enums\MutationType;
use NormCache\Invalidator;
use NormCache\Support\FailureReporter;
use NormCache\Support\QueryIdentity;
use NormCache\Support\QueryObserver;
use NormCache\Values\PrimaryKeyMetadata;

final class QueryBuilder extends Builder
{
    public array $fetchUsing = [];

    /** @var class-string|null */
    private ?string $modelClass = null;

    private ?string $modelTable = null;

    private ?PrimaryKeyMetadata $primaryKey = null;

    private ?string $deletedAtColumn = null;

    private bool $skipped = false;

    private ?int $ttl = null;

    private ?string $tag = null;

    public function getConnection(): Connection
    {
        /** @var Connection $connection */
        $connection = $this->connection;

        return $connection;
    }

    /**
     * @internal
     *
     * @param  class-string  $modelClass
     */
    public function enableCachingForModel(
        string $modelClass,
        string $modelTable,
        string $keyName,
        string $keyType,
        ?string $deletedAtColumn = null,
    ): static {
        $this->modelClass = $modelClass;
        $this->modelTable = $modelTable;
        $this->primaryKey = PrimaryKeyMetadata::fromKeyType($keyName, $keyType);
        $this->deletedAtColumn = $deletedAtColumn;

        return $this;
    }

    /**
     * @internal
     *
     * @return class-string|null
     */
    public function modelClass(): ?string
    {
        return $this->modelClass;
    }

    /** @internal */
    public function modelTable(): ?string
    {
        return $this->modelTable;
    }

    /** @internal */
    public function primaryKey(): ?PrimaryKeyMetadata
    {
        return $this->primaryKey;
    }

    /** @internal */
    public function deletedAtColumn(): ?string
    {
        return $this->deletedAtColumn;
    }

    public function withoutCache(): static
    {
        $this->skipped = true;

        return $this;
    }

    public function ttl(int $seconds): static
    {
        if ($seconds < 1) {
            throw new \InvalidArgumentException('NormCache TTL must be greater than zero.');
        }

        $this->ttl = $seconds;

        return $this;
    }

    /** @internal */
    public function configuredTtl(): ?int
    {
        return $this->ttl;
    }

    public function tag(string $tag): static
    {
        (new QueryIdentity)->tagHash($tag);
        $this->tag = $tag;

        return $this;
    }

    /** @internal */
    public function configuredTag(): ?string
    {
        return $this->tag;
    }

    protected function runSelect()
    {
        $this->applyBeforeQueryCallbacks();

        // Lazy compilation lets direct primary-key hits avoid building SQL.
        $statement = new QueryStatement(fn(): array => [$this->toSql(), $this->getBindings()]);
        $database = fn() => $this->connection->select(
            $statement->sql(),
            $statement->bindings(),
            !$this->useWritePdo,
            $this->fetchUsing,
        );

        $reason = $this->bypassReason();
        if ($reason !== null) {
            $this->observeBypass($reason, $statement);

            return $database();
        }

        return app(Engine::class)->select(
            $this,
            $statement,
            $database,
            fn() => $this->getConnection()->selectFromWriteConnection($statement->sql(), $statement->bindings()),
        );
    }

    public function exists()
    {
        $this->applyBeforeQueryCallbacks();
        $reason = $this->bypassReason();
        if ($reason !== null || app(CacheRuntime::class)->locallyReadable()) {
            $statement = new QueryStatement(fn(): array => [$this->grammar->compileExists($this), $this->getBindings()]);
            $this->observeBypass($reason ?? 'unsupported_query_shape', $statement);
        }

        return parent::exists();
    }

    public function insert(array $values): bool
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::INSERT,
            operation: fn(): bool => parent::insert($values),
            invalidate: static fn(bool $result): bool => $values !== [] && $result,
        );
    }

    public function insertOrIgnore(array $values): int
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::INSERT,
            operation: fn(): int => parent::insertOrIgnore($values),
        );
    }

    public function insertOrIgnoreReturning(array $values, array $returning = ['*'], $uniqueBy = null): mixed
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::INSERT,
            operation: fn(): mixed => parent::insertOrIgnoreReturning($values, $returning, $uniqueBy),
            invalidate: static fn($result): bool => $result->isNotEmpty(),
        );
    }

    public function insertGetId(array $values, $sequence = null)
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::INSERT,
            operation: fn() => parent::insertGetId($values, $sequence),
            invalidate: true,
        );
    }

    public function insertUsing(array $columns, $query): int
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::INSERT,
            operation: fn(): int => parent::insertUsing($columns, $query),
        );
    }

    public function insertOrIgnoreUsing(array $columns, $query): int
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::INSERT,
            operation: fn(): int => parent::insertOrIgnoreUsing($columns, $query),
        );
    }

    public function update(array $values): int
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::UPDATE,
            operation: fn(): int => parent::update($values),
            assigned: $values,
        );
    }

    public function updateFrom(array $values): int
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::UPDATE,
            operation: fn(): int => parent::updateFrom($values),
            assigned: $values,
        );
    }

    public function upsert(array $values, $uniqueBy, $update = null): int
    {
        if ($update === []) {
            return parent::upsert($values, $uniqueBy, $update);
        }

        return $this->writeWithInvalidation(
            mutation: MutationType::UPSERT,
            operation: fn(): int => parent::upsert($values, $uniqueBy, $update),
            invalidate: $values !== [],
            forceBroadInvalidation: true,
        );
    }

    public function delete($id = null)
    {
        return $this->writeWithInvalidation(
            mutation: MutationType::DELETE,
            operation: fn() => parent::delete($id),
        );
    }

    public function truncate(): void
    {
        $this->writeWithInvalidation(
            mutation: MutationType::TRUNCATE,
            operation: fn() => parent::truncate(),
            invalidate: true,
            forceBroadInvalidation: true,
        );
    }

    private function observeBypass(string $reason, QueryStatement $statement): void
    {
        $observer = app(QueryObserver::class);
        $observer->begin();
        $observer->bypass($this, $reason, $statement);
    }

    private function bypassReason(): ?string
    {
        if ($this->skipped) {
            return 'explicit_without_cache';
        }

        $connection = $this->getConnection();
        if ($connection->pretending()) {
            return 'connection_pretending';
        }

        if ($connection->transactionLevel() > 0) {
            app(Invalidator::class)->reconcileOrphaned($connection);

            return 'transaction_active';
        }

        if ($this->useWritePdo) {
            return 'write_pdo';
        }

        // An explicit read alias also uses the replica for its write PDO.
        if (str_ends_with($connection->getNameWithReadWriteType() ?? '', '::read')) {
            return 'read_replica_connection';
        }

        return $this->fetchUsing !== [] || $this->hasCustomDefaultFetchMode() ? 'custom_fetch_mode' : null;
    }

    /**
     * The operation's return value is always passed to $invalidate. Callables
     * that decide from builder state instead may declare no parameters.
     *
     * @param  bool|callable(mixed): bool|null  $invalidate
     */
    private function writeWithInvalidation(
        MutationType $mutation,
        callable $operation,
        bool|callable|null $invalidate = null,
        bool $forceBroadInvalidation = false,
        ?array $assigned = null,
    ): mixed {
        if ($this->getConnection()->pretending()) {
            return $operation();
        }

        try {
            $result = $operation();
        } catch (\Throwable $failure) {
            try {
                app(Invalidator::class)->afterWrite(
                    query: $this,
                    mutation: $mutation,
                    forceBroadInvalidation: true,
                    assigned: $assigned,
                );
            } catch (\Throwable $exception) {
                app(FailureReporter::class)->cacheUnavailable($exception);
            }

            throw $failure;
        }

        $shouldInvalidate = $invalidate === null
            ? $result > 0
            : (is_bool($invalidate) ? $invalidate : $invalidate($result));

        if ($shouldInvalidate) {
            app(Invalidator::class)->afterWrite(
                query: $this,
                mutation: $mutation,
                forceBroadInvalidation: $forceBroadInvalidation,
                assigned: $assigned,
            );
        }

        return $result;
    }

    private function hasCustomDefaultFetchMode(): bool
    {
        $options = (array) $this->getConnection()->getConfig('options');
        $mode = $options[\PDO::ATTR_DEFAULT_FETCH_MODE] ?? \PDO::FETCH_OBJ;

        return $mode !== \PDO::FETCH_OBJ;
    }
}
