<?php

namespace NormCache;

use Illuminate\Database\Connection;
use Illuminate\Database\Eloquent\Model;
use Illuminate\Support\Arr;
use Illuminate\Support\Facades\DB;
use NormCache\Cache\CacheRuntime;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\QueryIdentity;
use NormCache\Support\RedisStore;
use NormCache\Values\CacheConfig;
use NormCache\Values\PrimaryKeyMetadata;
use NormCache\Values\TableIdentity;

final readonly class CacheManager
{
    public function __construct(
        private CacheConfig $config,
        private CacheRuntime $runtime,
        private RedisStore $store,
        private CacheKeyBuilder $keys,
        private Invalidator $invalidator,
        private TableIdentityResolver $tables,
        private QueryIdentity $identity,
    ) {}

    /**
     * @param  Model|class-string<Model>|string|list<Model|class-string<Model>|string>  $targets
     */
    public function invalidate(Model|string|array $targets, ?string $connection = null): bool
    {
        $resolved = [];
        $success = true;

        foreach (Arr::wrap($targets) as $target) {
            $entry = $this->invalidationTarget($target, $connection);

            if ($entry === null) {
                $success = false;

                continue;
            }

            $resolved[] = $entry;
        }

        return $this->invalidator->invalidateTables($resolved) && $success;
    }

    /**
     * @param  Model|class-string<Model>  $model
     * @param  list<int|string>  $ids
     */
    public function invalidateRows(Model|string $model, array $ids, ?string $connection = null): bool
    {
        if (is_string($model)) {
            if (!is_subclass_of($model, Model::class)) {
                throw new \InvalidArgumentException(
                    'invalidateRows() expects an Eloquent model or model class name.',
                );
            }

            $model = new $model;
        }

        if ($ids === []) {
            return true;
        }

        if ($connection !== null) {
            $model = clone $model;
            $model->setConnection($connection);
        }
        $resolvedConnection = $model->getConnection();
        $table = $this->tables->resolve($resolvedConnection, $model->getTable());
        if ($table === null) {
            return false;
        }
        $target = [['table' => $table, 'connection' => $resolvedConnection]];
        $key = PrimaryKeyMetadata::fromKeyType($model->getKeyName(), $model->getKeyType());
        if ($key->family !== PrimaryKeyMetadata::INTEGER) {
            return $this->invalidator->invalidateTables($target);
        }

        $tokens = [];
        foreach ($ids as $id) {
            $token = $key->token($id);
            if ($token === null) {
                return $this->invalidator->invalidateTables($target);
            }
            $tokens[$token] = true;
            if (count($tokens) > $this->config->maxPreciseInvalidationKeys) {
                return $this->invalidator->invalidateTables($target);
            }
        }

        return $this->invalidator->invalidateTables($target, array_keys($tokens));
    }

    /** @return array{table: TableIdentity, connection: Connection}|null */
    private function invalidationTarget(mixed $target, ?string $connection): ?array
    {
        if (is_string($target) && is_a($target, Model::class, true)) {
            $target = new $target;
        }

        if ($target instanceof Model) {
            if ($connection !== null) {
                $target = clone $target;
                $target->setConnection($connection);
            }

            $resolvedConnection = $target->getConnection();
            $table = $this->tables->resolve($resolvedConnection, $target->getTable());

            return $table === null ? null : ['table' => $table, 'connection' => $resolvedConnection];
        }

        if (!is_string($target)) {
            throw new \InvalidArgumentException(
                'invalidate() expects Eloquent models, model class names, or table names.',
            );
        }

        $resolvedConnection = DB::connection($connection);
        $table = $this->tables->resolve($resolvedConnection, $target);

        return $table === null ? null : ['table' => $table, 'connection' => $resolvedConnection];
    }

    public function flushTag(string $tag): bool
    {
        $hash = $this->identity->tagHash($tag);

        return $this->increment($this->keys->tagVersion($hash));
    }

    public function flushAll(): bool
    {
        $this->runtime->forgetEpoch();

        return $this->increment($this->keys->epoch(), force: true);
    }

    public function withoutCache(callable $callback): mixed
    {
        return $this->runtime->withoutCache($callback);
    }

    public function disableCache(): bool
    {
        if (!$this->config->enabled) {
            return false;
        }

        try {
            $this->store->setRawForever($this->keys->disabled(), '1');
            $this->runtime->forgetEpoch();

            return true;
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);

            return false;
        }
    }

    public function enableCache(): ?int
    {
        if (!$this->config->enabled) {
            return null;
        }

        $this->runtime->forgetEpoch();

        try {
            return $this->store->enableCache(
                $this->keys->epoch(),
                $this->keys->disabled(),
            );
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);

            return null;
        }
    }

    public function cacheDisabled(): bool
    {
        if (!$this->config->enabled) {
            return false;
        }

        try {
            return $this->store->getRaw($this->keys->disabled()) !== null;
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);

            return false;
        }
    }

    private function increment(string $key, bool $force = false): bool
    {
        if (!$force && !$this->config->enabled) {
            return false;
        }

        try {
            $this->store->increment($key);

            return true;
        } catch (\Throwable $exception) {
            $this->runtime->fail($exception);

            return false;
        }
    }
}
