<?php

namespace NormCache\Values;

final readonly class BuildLease
{
    private const TOKEN_BYTES = 16;

    public static function newToken(): string
    {
        return bin2hex(random_bytes(self::TOKEN_BYTES));
    }

    /** @param ?array<string, ?string> $prefetched */
    public function __construct(
        public bool $owner,
        public string $buildingKey,
        public ?string $wakeKey,
        public ?string $token,
        public ?array $prefetched = null,
    ) {}
}
