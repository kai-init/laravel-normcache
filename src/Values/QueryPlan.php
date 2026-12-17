<?php

namespace NormCache\Values;

final readonly class QueryPlan
{
    public const CANONICAL = 'canonical';

    public const SCALAR = 'scalar';

    public const DIRECT_PK = 'direct-pk';

    private function __construct(
        public string $route,
        public TableIdentity $root,
        public PrimaryKeyMetadata $primaryKey,
        public ?string $primaryKeyToken = null,
        public ?string $softDeleteMode = null,
        public ?string $deletedAtColumn = null,
    ) {}

    public static function directPrimaryKey(
        TableIdentity $root,
        PrimaryKeyMetadata $primaryKey,
        string $primaryKeyToken,
        ?string $softDeleteMode,
        ?string $deletedAtColumn,
    ): self {
        return new self(
            self::DIRECT_PK,
            $root,
            $primaryKey,
            $primaryKeyToken,
            $softDeleteMode,
            $deletedAtColumn,
        );
    }

    public static function canonical(
        TableIdentity $root,
        PrimaryKeyMetadata $primaryKey,
    ): self {
        return new self(
            self::CANONICAL,
            $root,
            $primaryKey,
        );
    }

    public function isCanonical(): bool
    {
        return $this->route === self::CANONICAL;
    }

    public static function scalar(TableIdentity $root, PrimaryKeyMetadata $primaryKey): self
    {
        return new self(self::SCALAR, $root, $primaryKey);
    }

    public function isScalar(): bool
    {
        return $this->route === self::SCALAR;
    }

    public function isDirectPrimaryKey(): bool
    {
        return $this->route === self::DIRECT_PK;
    }
}
