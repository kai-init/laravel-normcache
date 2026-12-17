<?php

namespace NormCache\Values;

final readonly class TableIdentity
{
    public const FORMAT = 'nc-table';

    public function __construct(
        public string $driver,
        public string $connection,
        public string $sourceScope,
        public string $database,
        public string $schema,
        public string $prefix,
        public string $table,
        public string $encoded,
        public string $hash,
        public ?string $alias,
    ) {}

    public static function fromParts(
        string $driver,
        string $connection,
        string $database,
        string $schema,
        string $prefix,
        string $table,
        ?string $sourceScope = null,
        ?string $alias = null,
        ?string $identitySchema = null,
        ?string $identityTable = null,
    ): self {
        $sourceScope ??= $connection;

        if ($sourceScope === '') {
            throw new \InvalidArgumentException('NormCache table source scope must be non-empty.');
        }

        $encoded = self::encodeFields([
            self::FORMAT,
            $sourceScope,
            $driver,
            $database,
            $identitySchema ?? $schema,
            $identityTable ?? $prefix . $table,
        ]);

        return new self(
            driver: $driver,
            connection: $connection,
            sourceScope: $sourceScope,
            database: $database,
            schema: $schema,
            prefix: $prefix,
            table: $table,
            encoded: $encoded,
            hash: hash('xxh128', $encoded),
            alias: $alias,
        );
    }

    public function withAlias(string $alias): self
    {
        return new self(
            driver: $this->driver,
            connection: $this->connection,
            sourceScope: $this->sourceScope,
            database: $this->database,
            schema: $this->schema,
            prefix: $this->prefix,
            table: $this->table,
            encoded: $this->encoded,
            hash: $this->hash,
            alias: $alias,
        );
    }

    public function qualifiedTable(): string
    {
        return $this->schema === '' ? $this->table : $this->schema . '.' . $this->table;
    }

    /** @param list<string> $fields */
    public static function encodeFields(array $fields): string
    {
        $encoded = '';

        foreach ($fields as $field) {
            $encoded .= strlen($field) . ':' . $field;
        }

        return $encoded;
    }
}
