<?php

namespace NormCache\Planning;

use Illuminate\Contracts\Database\Query\Expression;
use NormCache\Database\QueryBuilder;
use NormCache\Values\PrimaryKeyMetadata;
use NormCache\Values\QueryPlan;
use NormCache\Values\TableIdentity;

final class QueryPlanner
{
    public function __construct(private readonly TableIdentityResolver $tables) {}

    public function plan(QueryBuilder $query): ?QueryPlan
    {
        $primaryKey = $query->primaryKey();
        $modelTable = $query->modelTable();
        if ($primaryKey === null || $modelTable === null || !$this->hasLocalReadShape($query)) {
            return null;
        }

        $root = $this->tables->resolve($query->getConnection(), $query->from);
        if (
            $root === null
            || ($query->from !== $modelTable
                && $root->hash !== $this->tables->resolve($query->getConnection(), $modelTable)?->hash)
        ) {
            return null;
        }

        if ($query->aggregate !== null) {
            $columns = $query->aggregate['columns'];
            $column = $columns[0] ?? null;
            if ($query->limit !== null
                || $query->offset !== null
                || !in_array($query->aggregate['function'], ['count', 'sum', 'avg'], true)
                || count($columns) !== 1
                || !is_string($column)
                || preg_match('/^(?:\*|(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?[a-zA-Z_][a-zA-Z0-9_]*)$/D', $column) !== 1
            ) {
                return null;
            }

            return QueryPlan::scalar($root, $primaryKey);
        }

        return $this->isWildcard($query, $root)
            ? ($this->directPlan($query, $root, $primaryKey) ?? QueryPlan::canonical($root, $primaryKey))
            : null;
    }

    /** @return array{tokens: list<string>, softDeleteMode: ?string}|null */
    public function knownPrimaryKeys(QueryBuilder $query, QueryPlan $plan): ?array
    {
        if (
            !$plan->isCanonical()
            || $plan->primaryKey->family !== PrimaryKeyMetadata::INTEGER
            || $query->limit !== null
            || $query->offset !== null
            || count($query->orders ?? []) !== 1
        ) {
            return null;
        }

        $order = $query->orders[0];
        if (
            isset($order['type'])
            || !isset($order['direction'])
            || !$this->resolvesToColumn($plan->root, $order['column'], $plan->primaryKey->column)
        ) {
            return null;
        }

        $predicate = $this->primaryKeyPredicate($query, $plan->root, $plan->primaryKey);
        if ($predicate === null) {
            return null;
        }
        [$inWhere, $mode] = $predicate;
        if (!in_array($inWhere['type'] ?? null, ['In', 'InRaw'], true) || !is_array($inWhere['values'] ?? null)) {
            return null;
        }

        $values = [];
        foreach ($inWhere['values'] as $value) {
            $token = $plan->primaryKey->token($value);
            if ($token === null) {
                return null;
            }
            $value = is_int($value) ? $value : $plan->primaryKey->valueFromToken($token);
            if (!is_int($value)) {
                return null;
            }
            $values[$token] = $value;
        }
        if ($order['direction'] === 'desc') {
            arsort($values, SORT_REGULAR);
        } else {
            asort($values, SORT_REGULAR);
        }

        return ['tokens' => array_keys($values), 'softDeleteMode' => $mode];
    }

    private function directPlan(
        QueryBuilder $query,
        TableIdentity $root,
        PrimaryKeyMetadata $primaryKey,
    ): ?QueryPlan {
        if (
            $query->configuredTag() !== null
            || $query->configuredTtl() !== null
            || $query->offset !== null
            || ($query->limit !== null && $query->limit !== 1)
            || !empty($query->orders)
        ) {
            return null;
        }

        $predicate = $this->primaryKeyPredicate($query, $root, $primaryKey);
        if ($predicate === null) {
            return null;
        }
        [$where, $softDeleteMode] = $predicate;
        if (
            ($where['type'] ?? null) !== 'Basic'
            || !in_array($where['operator'] ?? null, ['=', '=='], true)
        ) {
            return null;
        }
        $directToken = $primaryKey->token($where['value'] ?? null);
        if ($directToken === null) {
            return null;
        }

        $deletedAtColumn = $query->deletedAtColumn();

        return QueryPlan::directPrimaryKey(
            $root,
            $primaryKey,
            $directToken,
            $softDeleteMode,
            $deletedAtColumn,
        );
    }

    private function hasLocalReadShape(QueryBuilder $query): bool
    {
        if (
            !is_string($query->from)
            || !empty($query->joins)
            || $query->distinct
            || $query->groupLimit !== null
            || !empty($query->groups)
            || !empty($query->havings)
            || !empty($query->unions)
        ) {
            return false;
        }

        // Replacing the wildcard can change positional ordering in raw expressions.
        foreach ($query->orders ?? [] as $order) {
            if (!is_string($order['column'] ?? null) || $this->containsExpression($order)) {
                return false;
            }
        }

        return $this->hasLocalPredicates($query->wheres);
    }

    private function hasLocalPredicates(array $wheres): bool
    {
        foreach ($wheres as $where) {
            if ($where['type'] === 'Nested') {
                if (!$this->hasLocalPredicates($where['query']->wheres)) {
                    return false;
                }

                continue;
            }

            if (isset($where['sql']) || isset($where['query']) || $this->containsExpression($where)) {
                return false;
            }
        }

        return true;
    }

    private function containsExpression(array $parts): bool
    {
        foreach ($parts as $part) {
            if ($part instanceof Expression || (is_array($part) && $this->containsExpression($part))) {
                return true;
            }
        }

        return false;
    }

    private function isWildcard(QueryBuilder $query, TableIdentity $root): bool
    {
        if ($query->columns === null) {
            return true;
        }

        if (count($query->columns) !== 1) {
            return false;
        }

        $column = $query->columns[array_key_first($query->columns)];

        return is_string($column)
            && ($column === '*' || trim($column) === ($root->alias ?? $root->table) . '.*');
    }

    /** @return array{0: array<string, mixed>, 1: ?string}|null */
    private function primaryKeyPredicate(
        QueryBuilder $query,
        TableIdentity $root,
        PrimaryKeyMetadata $primaryKey,
    ): ?array {
        $primaryWhere = null;
        $deletedAt = $query->deletedAtColumn();
        $mode = $deletedAt === null ? null : 'with';

        foreach ($query->wheres as $where) {
            if (
                strtolower((string) ($where['boolean'] ?? 'and')) !== 'and'
                || !is_string($where['column'] ?? null)
            ) {
                return null;
            }
            if ($deletedAt !== null && $this->resolvesToColumn($root, $where['column'], $deletedAt)) {
                if (!in_array($where['type'] ?? null, ['Null', 'NotNull'], true) || $mode !== 'with') {
                    return null;
                }
                $mode = ($where['type'] ?? null) === 'NotNull' ? 'only' : 'default';

                continue;
            }

            if (
                $primaryWhere !== null
                || !$this->resolvesToColumn($root, $where['column'], $primaryKey->column)
            ) {
                return null;
            }
            $primaryWhere = $where;
        }

        if ($primaryWhere === null) {
            return null;
        }

        // setBindings() can change the executed IDs without changing the predicate.
        $expected = match ($primaryWhere['type']) {
            'Basic' => [$primaryWhere['value']],
            'In' => array_values($primaryWhere['values']),
            'InRaw' => [],
            default => null,
        };
        if ($query->getRawBindings()['where'] !== $expected) {
            return null;
        }

        return [$primaryWhere, $mode];
    }

    private function resolvesToColumn(
        TableIdentity $root,
        string $column,
        string $expected,
    ): bool {
        $parts = explode('.', trim($column));
        $unqualified = trim((string) array_pop($parts), '`"[]');

        if ($unqualified !== $expected) {
            return false;
        }

        if ($parts === []) {
            return true;
        }

        $qualifier = trim((string) array_pop($parts), '`"[]');

        if ($parts !== []) {
            return false;
        }

        return $qualifier === ($root->alias ?? $root->table);
    }
}
