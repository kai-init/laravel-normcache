<?php

namespace NormCache\Cache;

use Illuminate\Database\Connection;
use NormCache\Values\TableIdentity;

final class PendingInvalidations
{
    /** @var array<int, array<string, array{table: TableIdentity, broad: bool, tokens: array<string, true>}>> */
    public array $tables = [];

    /** @var array<int, string> */
    public array $global = [];

    /**
     * Keep each pending origin alive so its object ID cannot be reused.
     *
     * @var array<int, Connection>
     */
    public array $connections = [];

    /** @var array<int, true> */
    public array $commitAttempts = [];

    /** @var array<int, true> */
    public array $unconditional = [];
}
