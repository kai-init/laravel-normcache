<?php

namespace NormCache\Planning;

use Illuminate\Database\Connection;
use Illuminate\Database\MySqlConnection;
use Illuminate\Database\Schema\Builder;
use Illuminate\Database\SQLiteConnection;
use Illuminate\Database\SqlServerConnection;
use NormCache\Values\TableIdentity;

final class TableIdentityResolver
{
    private const MAX_MEMOIZED_TABLES = 256;

    /** @var \WeakMap<Connection, array{signature: array<int, mixed>, identities: array<string, TableIdentity>}> */
    private \WeakMap $connections;

    /** @var \WeakMap<\PDO, int> */
    private \WeakMap $mysqlCaseModes;

    public function __construct()
    {
        $this->connections = new \WeakMap;
        $this->mysqlCaseModes = new \WeakMap;
    }

    /** @param array<string, mixed> $config */
    public function sourceScope(array $config): ?string
    {
        $scope = $config['normcache_scope'] ?? $config['name'] ?? null;

        return is_string($scope) && $scope !== '' ? $scope : null;
    }

    public function resolve(Connection $connection, mixed $from): ?TableIdentity
    {
        if (!is_string($from)) {
            return null;
        }

        $config = $connection->getConfig();
        $sourceScope = $this->sourceScope($config);

        if ($sourceScope === null) {
            return null;
        }

        $metadata = $this->metadata($connection, $config, $sourceScope);

        $alias = null;
        if (strpbrk($from, " \t\r\n\f\v") !== false) {
            // Laravel's wrapTable checks for literal spaces before splitting the alias.
            if (stripos($from, ' as ') === false
                || preg_match('/(?:`[^`]*\s[^`]*`|"[^"]*\s[^"]*"|\[[^]]*\s[^]]*\])/u', $from) === 1
                || preg_match('/^(\S+)\s+as\s+(\S+)$/iD', $from, $matches) !== 1
            ) {
                return null;
            }

            [, $from, $alias] = $matches;
        }

        if ($connection instanceof SQLiteConnection && !str_contains($from, '.')) {
            $schema = $this->sqliteSchema($connection, $from);
            if ($schema === null) {
                return null;
            }
            $from = $schema . '.' . $from;
        }

        if (isset($metadata['identities'][$from])) {
            $identity = $metadata['identities'][$from];

            return $alias === null ? $identity : $identity->withAlias($alias);
        }

        $resolved = $this->resolveIdentity($connection, $from, $sourceScope);
        if ($resolved === null) {
            return null;
        }

        [$identity, $memoizable] = $resolved;
        if ($memoizable && count($metadata['identities']) < self::MAX_MEMOIZED_TABLES) {
            $metadata['identities'][$from] = $identity;
            $this->connections[$connection] = $metadata;
        }

        return $alias === null ? $identity : $identity->withAlias($alias);
    }

    /** @return array{TableIdentity, bool}|null */
    private function resolveIdentity(
        Connection $connection,
        string $table,
        string $sourceScope,
    ): ?array {
        if ($table === '' || strpbrk($table, '(){}:,*') !== false) {
            return null;
        }

        $driver = (string) $connection->getDriverName();
        $database = (string) $connection->getDatabaseName();
        $builder = $connection->getSchemaBuilder();

        try {
            [$schema, $resolvedTable] = $builder->parseSchemaAndTable($table);
        } catch (\InvalidArgumentException) {
            return null;
        }

        $schema ??= $this->defaultSchema($builder, $connection);
        $schema = trim($schema ?? '', '`"[]');
        $resolvedTable = trim($resolvedTable, '`"[]');
        if ($schema === '' || $resolvedTable === '') {
            return null;
        }

        $prefix = $connection->getTablePrefix();
        $identitySchema = $identityTable = null;
        $memoizable = true;
        if ($connection instanceof MySqlConnection) {
            $database = $schema;
            $physicalTable = $prefix . $resolvedTable;
            $lowerSchema = strtolower($schema);
            $lowerTable = strtolower($physicalTable);
            if ($lowerSchema !== $schema || $lowerTable !== $physicalTable) {
                $mode = $this->mysqlCaseMode($connection);
                if ($mode === null) {
                    return null;
                }

                // The mode belongs to the current PDO, not the Laravel connection wrapper.
                $memoizable = false;
                if ($mode !== 0) {
                    $database = $identitySchema = $lowerSchema;
                    $identityTable = $lowerTable;
                }
            }
        } elseif ($connection instanceof SQLiteConnection) {
            $prefix = strtolower($prefix);
            $schema = strtolower($schema);
            $resolvedTable = strtolower($resolvedTable);
            if ($schema === 'main') {
                if ($database === '' || str_contains($database, ':memory:')
                    || str_contains($database, '?mode=memory') || str_contains($database, '&mode=memory')) {
                    return null;
                }
                $database = realpath($database) ?: $database;
            } else {
                $database = $this->sqliteAttachmentFile($connection, $schema);
                if ($database === null) {
                    return null;
                }

                // Keep the SQL schema alias, but share identity with other handles to the file.
                $identitySchema = 'main';
                $memoizable = false;
            }
        }

        return [TableIdentity::fromParts(
            driver: $driver,
            connection: (string) $connection->getName(),
            database: $database,
            schema: $schema,
            prefix: $prefix,
            table: $resolvedTable,
            sourceScope: $sourceScope,
            identitySchema: $identitySchema,
            identityTable: $identityTable,
        ), $memoizable];
    }

    private function mysqlCaseMode(MySqlConnection $connection): ?int
    {
        try {
            $pdo = $connection->getPdo();
            if (isset($this->mysqlCaseModes[$pdo])) {
                return $this->mysqlCaseModes[$pdo];
            }

            $value = ($pdo->query('select @@lower_case_table_names') ?: null)?->fetchColumn();
            if (in_array($value, [0, 1, 2, '0', '1', '2'], true)) {
                return $this->mysqlCaseModes[$pdo] = (int) $value;
            }
        } catch (\Throwable) {
            // An unverified case mode cannot safely share a mixed-case cache key.
        }

        return null;
    }

    private function sqliteSchema(SQLiteConnection $connection, string $table): ?string
    {
        // Attachments and temporary tables can change without replacing the PDO.
        $pdo = $connection->getRawPdo();
        if (!$pdo instanceof \PDO) {
            return 'main';
        }

        try {
            $databases = $pdo->query('pragma database_list')->fetchAll(\PDO::FETCH_COLUMN, 1);
            if ($databases === ['main']) {
                return 'main';
            }

            $lookup = $pdo->prepare(
                "select t.schema from pragma_table_list(?) t join pragma_database_list d on d.name = t.schema
                 order by t.schema = 'temp' desc, d.seq limit 1"
            );
            $lookup->execute([$connection->getTablePrefix() . $table]);
            $schema = $lookup->fetchColumn();

            return is_string($schema) ? $schema : null;
        } catch (\Throwable) {
            return null;
        }
    }

    private function sqliteAttachmentFile(SQLiteConnection $connection, string $schema): ?string
    {
        if ($schema === 'temp' || $connection->getRawReadPdo() !== null) {
            return null;
        }

        try {
            $databases = $connection->getPdo()->query('pragma database_list');
            if ($databases === false) {
                return null;
            }

            foreach ($databases->fetchAll(\PDO::FETCH_ASSOC) as $database) {
                if (strtolower($database['name']) === $schema) {
                    $file = $database['file'];

                    return $file === '' ? null : (realpath($file) ?: null);
                }
            }
        } catch (\Throwable) {
            // The alias is local to the PDO and may be absent or detached.
        }

        return null;
    }

    private function defaultSchema(Builder $builder, Connection $connection): ?string
    {
        $schemas = $builder->getCurrentSchemaListing();
        if ($schemas === null) {
            $schema = $connection->getConfig('schema') ?? ($connection instanceof SqlServerConnection ? 'dbo' : null);

            return is_string($schema) ? $schema : null;
        }

        $path = $connection->getConfig('search_path') ?? $connection->getConfig('schema');
        if ($path === '' || $path === [] || str_contains(implode(',', (array) $path), '$user')) {
            return null;
        }

        return count($schemas) === 1 ? $schemas[0] : null;
    }

    /**
     * @param  array<string, mixed>  $config
     * @return array{signature: array<int, mixed>, identities: array<string, TableIdentity>}
     */
    private function metadata(Connection $connection, array $config, string $sourceScope): array
    {
        $signature = [
            $sourceScope,
            (string) $connection->getDriverName(),
            (string) $connection->getDatabaseName(),
            (string) $connection->getTablePrefix(),
            $config['search_path'] ?? null,
            $config['schema'] ?? null,
        ];
        $metadata = $this->connections[$connection] ?? null;

        if ($metadata === null || $metadata['signature'] !== $signature) {
            $metadata = ['signature' => $signature, 'identities' => []];
            $this->connections[$connection] = $metadata;
        }

        return $metadata;
    }
}
