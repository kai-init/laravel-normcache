<?php

namespace NormCache\Cache;

use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\FailureReporter;
use NormCache\Support\RedisStore;
use NormCache\Values\CacheConfig;

final class CacheRuntime
{
    private bool $available = true;

    private int $readBypassDepth = 0;

    private ?string $epoch = null;

    private ?float $epochReadAt = null;

    private ?bool $runtimeDisabled = null;

    public function __construct(
        private readonly CacheConfig $config,
        private readonly RedisStore $store,
        private readonly CacheKeyBuilder $keys,
        private readonly FailureReporter $failures,
    ) {}

    public function locallyReadable(): bool
    {
        return $this->readBypassDepth === 0 && $this->config->enabled && $this->available;
    }

    /** @phpstan-impure */
    public function readable(?string $expectedEpoch = null): bool
    {
        $epoch = $this->readableEpoch();

        return $epoch !== null && ($expectedEpoch === null || $epoch === $expectedEpoch);
    }

    public function readableEpoch(): ?string
    {
        if (!$this->locallyReadable()) {
            return null;
        }

        try {
            $epoch = $this->resolveState();

            return $this->runtimeDisabled ? null : $epoch;
        } catch (\Throwable $exception) {
            $this->fail($exception);

            return null;
        }
    }

    public function invalidating(): bool
    {
        if (!$this->config->enabled) {
            return false;
        }

        if (!$this->available) {
            return true;
        }

        try {
            if ($this->runtimeDisabled !== false) {
                $this->forgetEpoch();
            }

            $this->resolveState();

            return !$this->runtimeDisabled;
        } catch (\Throwable) {
            return true;
        }
    }

    public function epoch(): string
    {
        return $this->resolveState();
    }

    public function rememberState(string $epoch, bool $disabled): void
    {
        $this->epoch = $epoch;
        $this->epochReadAt = microtime(true);
        $this->runtimeDisabled = $disabled;
    }

    public function needsRefresh(): bool
    {
        return $this->epoch === null || $this->epochExpired();
    }

    public function forgetEpoch(): void
    {
        $this->epoch = null;
        $this->epochReadAt = null;
        $this->runtimeDisabled = null;
    }

    private function epochExpired(): bool
    {
        $interval = $this->config->epochRefreshSeconds;

        return $interval > 0
            && $this->epochReadAt !== null
            && (microtime(true) - $this->epochReadAt) >= $interval;
    }

    public function withoutCache(callable $callback): mixed
    {
        $this->readBypassDepth++;

        try {
            return $callback();
        } finally {
            $this->readBypassDepth--;
        }
    }

    public function available(): bool
    {
        return $this->available;
    }

    public function disable(): void
    {
        $this->available = false;
    }

    public function fail(\Throwable $exception): void
    {
        $this->disable();
        $this->failures->cacheUnavailable($exception);
    }

    private function resolveState(): string
    {
        if ($this->epoch !== null && !$this->epochExpired()) {
            return $this->epoch;
        }

        $epochKey = $this->keys->epoch();
        $disabledKey = $this->keys->disabled();
        $values = $this->store->mget([$epochKey, $disabledKey]);
        $epoch = $values[$epochKey] ?? '0';
        $this->rememberState($epoch, ($values[$disabledKey] ?? null) !== null);

        return $epoch;
    }
}
