<?php

namespace NormCache\Planning;

use Illuminate\Contracts\Database\Query\Expression;
use Illuminate\Database\Query\Builder as IlluminateQueryBuilder;
use Illuminate\Database\Query\JoinClause;
use NormCache\Database\QueryBuilder;
use NormCache\Values\PrimaryKeyMetadata;

final class MutationKeyExtractor
{
    /**
     * @param  array<string, mixed>|null  $assigned
     * @return list<string>|null
     */
    public function extractMutation(
        QueryBuilder $query,
        PrimaryKeyMetadata $primaryKey,
        ?array $assigned,
    ): ?array {
        if (!empty($query->joins) || !empty($query->unions) || $this->containsOpaqueSql($query)) {
            return null;
        }
        $columns = $this->primaryKeyColumns($query, $primaryKey);
        if ($columns === null) {
            return null;
        }

        $bound = $this->boundGroup($query, $primaryKey, $columns);
        if ($bound === null) {
            return null;
        }

        foreach ($assigned ?? [] as $column => $value) {
            if (!in_array($column, $columns, true)) {
                if ($this->couldAssignPrimaryKey($column, $primaryKey)) {
                    return null;
                }

                continue;
            }

            $token = $primaryKey->token($value);
            if ($token === null) {
                return null;
            }

            $bound[$token] = true;
        }

        $tokens = array_keys($bound);
        sort($tokens, SORT_STRING);

        return $tokens;
    }

    /** @return list<string>|null */
    public function extract(
        QueryBuilder $query,
        PrimaryKeyMetadata $primaryKey,
    ): ?array {
        return $this->extractMutation($query, $primaryKey, null);
    }

    /**
     * @param  list<string>  $columns
     * @return array<string, true>|null
     */
    private function boundGroup(
        IlluminateQueryBuilder $query,
        PrimaryKeyMetadata $primaryKey,
        array $columns,
        int $depth = 0,
    ): ?array {
        if ($depth > 16) {
            return null;
        }

        $bound = null;
        $union = [];
        $bindings = [];
        foreach ($query->wheres as $index => $where) {
            $values = match ($where['type']) {
                'Basic' => [$where['value']],
                'In', 'NotIn' => $where['values'],
                'InRaw', 'NotInRaw', 'Null', 'NotNull', 'Column' => [],
                'Nested' => $where['query']->getRawBindings()['where'],
                'Exists', 'NotExists' => $where['query']->getBindings(),
                default => null,
            };
            if ($values === null) {
                return null;
            }
            array_push($bindings, ...array_values($values));

            $boolean = strtolower((string) ($where['boolean'] ?? 'and'));
            if ($boolean === 'or' && $index !== 0) {
                // WHERE clauses are OR-separated conjunctions (SQL AND binds first).
                if ($bound === null) {
                    return null;
                }
                $union += $bound;
                $bound = null;
            } elseif ($boolean !== 'and') {
                return null;
            }

            if (($where['type'] ?? null) === 'Nested') {
                $nested = $where['query'] ?? null;
                $current = $nested instanceof IlluminateQueryBuilder
                    && $nested->from === $query->from
                    && empty($nested->joins)
                    ? $this->boundGroup($nested, $primaryKey, $columns, $depth + 1)
                    : null;
                if ($current !== null) {
                    $bound = $bound === null ? $current : array_intersect_key($bound, $current);
                }

                continue;
            }

            if (!in_array($where['column'] ?? null, $columns, true)) {
                continue;
            }

            $current = $this->leafTokens($where, $primaryKey);
            if ($current === null) {
                return null;
            }

            $bound = $bound === null ? $current : array_intersect_key($bound, $current);
        }

        return $bound === null || $bindings !== $query->getRawBindings()['where']
            ? null
            : $union + $bound;
    }

    /**
     * @param  array<string, mixed>  $where
     * @return array<string, true>|null
     */
    private function leafTokens(array $where, PrimaryKeyMetadata $primaryKey): ?array
    {
        $values = match ($where['type'] ?? null) {
            'Basic' => in_array($where['operator'] ?? null, ['=', '=='], true)
                ? [$where['value'] ?? null]
                : null,
            'In', 'InRaw' => $where['values'] ?? null,
            default => null,
        };

        if (!is_array($values)) {
            return null;
        }

        $tokens = [];
        foreach ($values as $value) {
            if ($value instanceof Expression) {
                return null;
            }

            $token = $primaryKey->token($value);
            if ($token === null) {
                return null;
            }

            $tokens[$token] = true;
        }

        return $tokens;
    }

    /** @return list<string>|null */
    private function primaryKeyColumns(QueryBuilder $query, PrimaryKeyMetadata $primaryKey): ?array
    {
        $key = $primaryKey->column;
        if (
            !is_string($query->from)
            || preg_match('/^[a-z_][a-z0-9_]*$/iD', $key) !== 1
            || preg_match('/^(?:([a-z_][a-z0-9_]*)\.)?([a-z_][a-z0-9_]*)(?: +as +([a-z_][a-z0-9_]*))?$/iD', $query->from, $parts) !== 1
        ) {
            return null;
        }

        $columns = [$key, ($parts[3] ?? $parts[2]) . '.' . $key];
        if (!isset($parts[3]) && $parts[1] !== '' && $query->getConnection()->getTablePrefix() === '') {
            $columns[] = $parts[1] . '.' . $parts[2] . '.' . $key;
        }

        return $columns;
    }

    private function couldAssignPrimaryKey(string|int $column, PrimaryKeyMetadata $primaryKey): bool
    {
        $base = explode('->', (string) $column, 2)[0];
        $position = strrpos($base, '.');
        $leaf = $position === false ? $base : substr($base, $position + 1);

        return strcasecmp(trim($leaf, '`"[]'), $primaryKey->column) === 0;
    }

    private function containsOpaqueSql(mixed $value): bool
    {
        if ($value instanceof Expression) {
            return true;
        }

        if ($value instanceof JoinClause && $this->containsOpaqueSql($value->table)) {
            return true;
        }

        if ($value instanceof IlluminateQueryBuilder) {
            return $this->containsOpaqueSql([
                $value->columns, $value->from, $value->joins, $value->wheres,
                $value->groups, $value->havings, $value->orders, $value->unions, $value->unionOrders,
            ]);
        }

        if (!is_array($value)) {
            return false;
        }

        if (
            isset($value['type'])
            && is_string($value['type'])
            && strcasecmp($value['type'], 'Raw') === 0
        ) {
            return true;
        }

        foreach ($value as $item) {
            if ($this->containsOpaqueSql($item)) {
                return true;
            }
        }

        return false;
    }
}
