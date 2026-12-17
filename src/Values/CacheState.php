<?php

namespace NormCache\Values;

final readonly class CacheState
{
    public function __construct(
        public string $key,
        public string $epoch,
        public string $version,
        public string $generation,
        public ?string $tag,
        public ?string $tagKey,
    ) {}

    /** Value equality: readonly objects still compare by identity under ===. */
    public function equals(self $other): bool
    {
        return $this == $other;
    }
}
