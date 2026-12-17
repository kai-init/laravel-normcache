<?php

namespace NormCache\Support;

use Illuminate\Redis\Connections\Connection;
use Illuminate\Redis\Connections\PhpRedisClusterConnection;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\Connections\PredisClusterConnection;
use Illuminate\Support\Facades\Redis;
use NormCache\Values\CacheConfig;
use Predis\NotSupportedException;
use Predis\Response\ServerException;

final class RedisStore
{
    private ?Connection $connection = null;

    /** @var array<string, string> */
    private static array $shas = [];

    public function __construct(
        private readonly CacheConfig $config,
    ) {}

    public function getRaw(string $key): ?string
    {
        return $this->withRawValues(static function (Connection $connection) use ($key): ?string {
            $value = $connection->get($key);

            return $value !== null && $value !== false ? $value : null;
        });
    }

    public function readHashField(string $key, string $field): ?string
    {
        return $this->withRawValues(static function (Connection $connection) use ($key, $field): ?string {
            $value = $connection->hget($key, $field);

            return is_string($value) ? $value : null;
        });
    }

    public function setRawForever(string $key, string $value): void
    {
        $this->withRawValues(function (Connection $connection) use ($key, $value): void {
            $this->phpRedisResult($connection, $connection->set($key, $value));
        });
    }

    public function setRaw(string $key, string $value, int $ttl): void
    {
        $this->withRawValues(function (Connection $connection) use ($key, $value, $ttl): void {
            $this->phpRedisResult($connection, $connection->setex($key, $ttl, $value));
        });
    }

    /**
     * @param  list<string>  $readKeys
     * @return array{bool, ?string, ?array<string, ?string>}
     */
    public function claimBuild(string $key, string $token, int $ttl, array $readKeys = []): array
    {
        $result = (array) $this->script(
            RedisScripts::get('claim_build'),
            [$key, ...$readKeys],
            [$token, (string) $ttl],
        );
        $owner = is_string($result[1] ?? null) && $result[1] !== ''
            ? $result[1]
            : null;

        return [(int) ($result[0] ?? 0) === 1, $owner, isset($result[2]) ? $this->mapMgetValues($readKeys, $result[2]) : null];
    }

    public function releaseBuilding(
        string $buildingKey,
        string $wakeKey,
        string $token,
    ): bool {
        return $this->publishVersionedEntries(
            entryKeys: [],
            entryPayloads: [],
            ttl: 1,
            versionKeys: [],
            expectedVersions: [],
            buildingKey: $buildingKey,
            wakeKey: $wakeKey,
            token: $token,
        );
    }

    /**
     * @param  list<string>  $entryKeys
     * @param  list<string>  $entryPayloads
     * @param  list<string>  $versionKeys
     * @param  list<string>  $expectedVersions
     */
    public function publishVersionedEntries(
        array $entryKeys,
        array $entryPayloads,
        int $ttl,
        array $versionKeys,
        array $expectedVersions,
        string $buildingKey,
        string $wakeKey,
        string $token,
        ?string $membershipKey = null,
        ?string $membershipPayload = null,
        int $membershipTtl = 0,
        string $overlay = '',
    ): bool {
        $keys = [$buildingKey, $wakeKey, ...$versionKeys, ...$entryKeys];
        if ($membershipKey !== null) {
            $keys[] = $membershipKey;
        }

        return (bool) $this->script(
            RedisScripts::get('publish_versioned_entries'),
            $keys,
            [
                (string) count($versionKeys),
                (string) $ttl,
                $token,
                (string) $this->config->stampedeWakeTokens,
                (string) $this->config->wakeTtl(),
                $membershipKey === null ? '0' : (string) $membershipTtl,
                ...$expectedVersions,
                ...$entryPayloads,
                $membershipPayload ?? '',
                $overlay,
            ],
        );
    }

    /**
     * @param  list<string>  $runtimeKeys
     * @return array<int, mixed>
     */
    public function fetchTableQuery(
        string $versionKey,
        string $generationKey,
        string $tablePrefix,
        string $namespace,
        string $queryHash,
        ?string $claimToken = null,
        int $leaseTtl = 0,
        bool $includeRows = false,
        array $runtimeKeys = [],
    ): array {
        return (array) $this->script(
            RedisScripts::get('fetch_table_query'),
            [$versionKey, $generationKey, $tablePrefix, ...$runtimeKeys],
            [$namespace, $queryHash, $claimToken ?? '', (string) $leaseTtl, $includeRows ? (string) RedisProtocol::INLINE_MEMBERSHIP_BYTES : '0'],
        );
    }

    /**
     * @param  list<string>  $runtimeKeys
     * @return array<int, mixed>
     */
    public function fetchRow(
        string $generationKey,
        string $tablePrefix,
        string $primaryKeyToken,
        ?string $claimToken = null,
        int $leaseTtl = 0,
        array $runtimeKeys = [],
    ): array {
        return (array) $this->script(
            RedisScripts::get('fetch_row'),
            [$generationKey, $tablePrefix, ...$runtimeKeys],
            [$primaryKeyToken, $claimToken ?? '', (string) $leaseTtl],
        );
    }

    public function increment(string $key): int
    {
        return (int) $this->withRetryingConnection(function (Connection $connection) use ($key): mixed {
            $result = $connection->incr($key);

            return $this->phpRedisResult($connection, $result);
        });
    }

    /** @param list<string> $tokens */
    public function invalidateTableState(
        string $versionKey,
        string $generationKey,
        string $mode,
        array $tokens,
        string $rowPrefix,
    ): void {
        $this->invalidateTableStates([[
            'versionKey' => $versionKey,
            'generationKey' => $generationKey,
            'mode' => $mode,
            'tokens' => $tokens,
            'rowPrefix' => $rowPrefix,
        ]]);
    }

    /**
     * @param  list<array{
     *     versionKey: string,
     *     generationKey: string,
     *     mode: string,
     *     tokens: list<string>,
     *     rowPrefix: string
     * }>  $states
     */
    public function invalidateTableStates(array $states): void
    {
        if ($states === []) {
            return;
        }

        $this->withRetryingConnection(function (Connection $connection) use ($states): void {
            $cluster = count($states) > 1 && $this->isCluster($connection);
            $batches = $cluster ? array_chunk($states, 1) : [$states];

            foreach ($batches as $batch) {
                $keys = [];
                $args = [];

                foreach ($batch as $state) {
                    $keys[] = $state['versionKey'];
                    $keys[] = $state['generationKey'];
                    $keys[] = $state['rowPrefix'];
                    $args[] = $state['mode'];
                    $args[] = (string) count($state['tokens']);
                    array_push($args, ...$state['tokens']);
                }

                $this->evaluate($connection, RedisScripts::get('invalidate_tables'), $keys, $args);
            }
        });
    }

    public function enableCache(string $epochKey, string $disabledKey): int
    {
        return (int) $this->script(
            RedisScripts::get('enable_cache'),
            [$epochKey, $disabledKey],
        );
    }

    public function brpop(string $key, float $timeoutSeconds): bool
    {
        return $this->withRawValues(static function (Connection $connection) use ($key, $timeoutSeconds): bool {
            $result = $connection->brpop($key, $timeoutSeconds);

            return $result !== null && $result !== false;
        }, retry: false);
    }

    /**
     * @param  list<string>  $keys
     * @param  list<mixed>  $args
     */
    private function script(string $script, array $keys, array $args = []): mixed
    {
        return $this->withRetryingConnection(
            fn(Connection $connection): mixed => $this->evaluate($connection, $script, $keys, $args),
        );
    }

    /**
     * @param  list<string>  $keys
     * @param  list<mixed>  $args
     */
    private function evaluate(
        Connection $connection,
        string $script,
        array $keys,
        array $args,
    ): mixed {
        $keyCount = count($keys);
        $arguments = [...$keys, ...$args];
        $sha = self::$shas[$script] ??= sha1($script);

        try {
            if ($connection instanceof PhpRedisConnection) {
                $result = $connection->client()->evalSha($sha, $arguments, $keyCount);
            } else {
                $result = $connection->command('evalsha', [$sha, $keyCount, ...$arguments]);
            }

            return $this->phpRedisResult($connection, $result);
        } catch (\Throwable $exception) {
            if (
                !str_contains(strtolower($exception->getMessage()), 'noscript')
                && !($exception instanceof NotSupportedException
                    && str_contains($exception->getMessage(), 'EVALSHA'))
            ) {
                throw $exception;
            }
        }

        $result = $connection instanceof PhpRedisConnection
            ? $connection->eval($script, $keyCount, ...$arguments)
            : $connection->command('eval', [$script, $keyCount, ...$arguments]);

        return $this->phpRedisResult($connection, $result);
    }

    private function phpRedisResult(Connection $connection, mixed $result): mixed
    {
        if ($connection instanceof PhpRedisConnection && $result === false) {
            $client = $connection->client();
            $error = $client->getLastError();
            $client->clearLastError();

            throw new \RuntimeException($error ?: 'Redis command execution failed.');
        }

        return $result;
    }

    /**
     * @param  list<string>  $keys
     * @return array<string, ?string>
     */
    public function mget(array $keys): array
    {
        if ($keys === []) {
            return [];
        }

        return $this->withRawValues(function (Connection $connection) use ($keys): array {
            if ($connection instanceof PredisClusterConnection) {
                $groups = $this->groupByHashTag($keys);

                if (count($groups) === 1) {
                    return $this->mapMgetValues($groups[0], $connection->mget($groups[0]));
                }

                try {
                    $replies = $connection->pipeline(static function ($pipeline) use ($groups): void {
                        foreach ($groups as $group) {
                            $pipeline->mget(...$group);
                        }
                    });
                } catch (ServerException $exception) {
                    if (
                        !str_starts_with($exception->getMessage(), 'MOVED ')
                        && !str_starts_with($exception->getMessage(), 'ASK ')
                    ) {
                        throw $exception;
                    }

                    $replies = array_map(
                        static fn(array $group): mixed => $connection->command('mget', $group),
                        $groups,
                    );
                }

                $values = [];

                foreach ($groups as $groupIndex => $group) {
                    $values += $this->mapMgetValues($group, $replies[$groupIndex] ?? []);
                }

                return $values;
            }

            // PhpRedis (standalone or cluster) fans a cross-slot MGET out to the owning
            // nodes itself — only Predis's cluster client needs the manual grouping above.
            return $this->mapMgetValues($keys, $connection->mget($keys));
        });
    }

    public function supportsAtomicMget(): bool
    {
        return !$this->isCluster($this->connection());
    }

    private function isCluster(Connection $connection): bool
    {
        return $connection instanceof PredisClusterConnection || $connection instanceof PhpRedisClusterConnection;
    }

    private function withRawValues(callable $callback, bool $retry = true): mixed
    {
        $operation = static function (Connection $connection) use ($callback): mixed {
            if ($connection instanceof PhpRedisConnection) {
                return $connection->withoutSerializationOrCompression(
                    static fn(): mixed => $callback($connection),
                );
            }

            return $callback($connection);
        };

        return $retry
            ? $this->withRetryingConnection($operation)
            : $operation($this->connection());
    }

    private function withRetryingConnection(callable $operation): mixed
    {
        try {
            return $operation($this->connection());
        } catch (\Exception) {
            $this->connection = null;
            Redis::purge($this->config->connection);

            return $operation($this->connection());
        }
    }

    private function connection(): Connection
    {
        try {
            return $this->connection ??= Redis::connection($this->config->connection);
        } catch (\InvalidArgumentException $exception) {
            throw new \RuntimeException($exception->getMessage(), previous: $exception);
        }
    }

    /**
     * @param  list<string>  $keys
     * @return array<string, ?string>
     */
    private function mapMgetValues(array $keys, mixed $raw): array
    {
        if (!is_array($raw)) {
            throw new \UnexpectedValueException('Redis MGET must return an array.');
        }

        $values = [];

        foreach ($keys as $i => $key) {
            $value = $raw[$i] ?? null;
            $values[$key] = $value !== null && $value !== false ? $value : null;
        }

        return $values;
    }

    /**
     * @param  list<string>  $keys
     * @return list<list<string>>
     */
    private function groupByHashTag(array $keys): array
    {
        $groups = [];

        foreach ($keys as $key) {
            $open = strpos($key, '{');
            $close = $open === false ? false : strpos($key, '}', $open + 1);
            $group = $close !== false && $close - $open > 1
                ? 'tag:' . substr($key, $open + 1, $close - $open - 1)
                : 'key:' . $key;

            $groups[$group][] = $key;
        }

        return array_values($groups);
    }
}
