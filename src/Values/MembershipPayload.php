<?php

namespace NormCache\Values;

final readonly class MembershipPayload
{
    /** @param list<string> $ids
     */
    public function __construct(
        public bool $valid,
        public array $ids = [],
        public ?string $epoch = null,
        public ?string $generation = null,
        public ?string $tagVersion = null,
    ) {}

    public static function corrupt(): self
    {
        return new self(false);
    }
}
