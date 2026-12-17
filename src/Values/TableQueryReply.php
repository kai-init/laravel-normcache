<?php

namespace NormCache\Values;

final readonly class TableQueryReply
{
    /** @param ?array<int, mixed> $rows */
    public function __construct(
        public string $kind,
        public string $version,
        public ?string $generation,
        public ?string $payload,
        public bool $isOwner,
        public ?string $ownerToken,
        public ?array $rows,
    ) {}
}
