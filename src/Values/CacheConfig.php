<?php

namespace NormCache\Values;

final readonly class CacheConfig
{
    private const WAKE_MARGIN_SECONDS = 5;

    public const MAX_PRECISE_INVALIDATION_KEYS = 1000;

    public const MAX_STAMPEDE_WAKE_TOKENS = 1000;

    public function __construct(
        public string $connection,
        public string $keyPrefix,
        public string $serializer,
        public int $rowTtl,
        public int $queryTtl,
        public int $maxPreciseInvalidationKeys,
        public int $buildingLockTtl,
        public int $stampedeWaitMs,
        public int $stampedeWakeTokens,
        public int $epochRefreshSeconds,
        public bool $enabled,
        public bool $dispatchEvents,
        public bool $debugbar,
    ) {}

    public function wakeTtl(): int
    {
        return $this->buildingLockTtl + (int) ceil($this->stampedeWaitMs / 1000) + self::WAKE_MARGIN_SECONDS;
    }

    /** @param array<string, mixed> $values */
    public static function fromArray(array $values): self
    {
        $keyPrefix = (string) $values['key_prefix'];

        if (str_contains($keyPrefix, '{') || str_contains($keyPrefix, '}')) {
            throw new \InvalidArgumentException('NormCache key_prefix must not contain Redis hash-tag braces.');
        }

        return new self(
            connection: (string) $values['connection'],
            keyPrefix: $keyPrefix,
            serializer: self::serializer($values['serializer']),
            rowTtl: self::integer($values, 'row_ttl'),
            queryTtl: self::integer($values, 'query_ttl'),
            maxPreciseInvalidationKeys: self::integer(
                $values,
                'max_precise_invalidation_keys',
                maximum: self::MAX_PRECISE_INVALIDATION_KEYS,
            ),
            buildingLockTtl: self::integer($values, 'building_lock_ttl'),
            stampedeWaitMs: self::integer($values, 'stampede_wait_ms'),
            stampedeWakeTokens: self::integer(
                $values,
                'stampede_wake_tokens',
                maximum: self::MAX_STAMPEDE_WAKE_TOKENS,
            ),
            epochRefreshSeconds: self::integer($values, 'epoch_refresh_seconds', minimum: 0),
            enabled: (bool) $values['enabled'],
            dispatchEvents: (bool) $values['events'],
            debugbar: (bool) $values['debugbar'],
        );
    }

    private static function serializer(mixed $value): string
    {
        if (!is_string($value) || !in_array($value, ['auto', 'php', 'igbinary'], true)) {
            throw new \InvalidArgumentException(
                'NormCache serializer must be auto, php, or igbinary.',
            );
        }

        return $value;
    }

    /** @param array<string, mixed> $values */
    private static function integer(
        array $values,
        string $key,
        int $minimum = 1,
        ?int $maximum = null,
    ): int {
        $value = (int) $values[$key];

        if ($value < $minimum) {
            throw new \InvalidArgumentException("NormCache {$key} must be at least {$minimum}.");
        }

        if ($maximum !== null && $value > $maximum) {
            throw new \InvalidArgumentException("NormCache {$key} must not exceed {$maximum}.");
        }

        return $value;
    }
}
