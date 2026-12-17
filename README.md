# Laravel NormCache

**Redis-backed query caching for Laravel Eloquent.**

[![Tests](https://github.com/kai-init/laravel-normcache/actions/workflows/tests.yml/badge.svg)](https://github.com/kai-init/laravel-normcache/actions/workflows/tests.yml)
[![PHPStan](https://img.shields.io/badge/PHPStan-level%205-brightgreen.svg)](phpstan.neon)
[![Packagist](https://img.shields.io/packagist/v/kai-init/laravel-normcache.svg)](https://packagist.org/packages/kai-init/laravel-normcache)
[![License](https://img.shields.io/github/license/kai-init/laravel-normcache.svg)](LICENSE)

Requires PHP 8.2+, Laravel 12 or 13, and Redis 6.0+.

## Features

- **Normalized caching** shares model rows across queries.
- **Partial hits** load only missing rows from the database.
- **Result overlays** serve eligible warm queries directly from a cached result.
- **Automatic invalidation** keeps cached results fresh after writes through opted-in models and their builders.

## Install

```bash
composer require kai-init/laravel-normcache
```

Upgrading from 3.x? See [Upgrading from 3.x](CHANGELOG.md#upgrading-from-3x) before deploying.

Add `Cacheable` to each model you want to cache:

```php
use Illuminate\Database\Eloquent\Model;
use NormCache\Traits\Cacheable;

class Post extends Model
{
    use Cacheable;
}
```

## Usage

Use Eloquent as usual. Set a TTL (seconds), group queries by tag, or bypass the cache when needed:

```php
use NormCache\Facades\NormCache;

Post::find(1);
Post::where('published', true)->get();
Post::query()->ttl(600)->get();
Post::query()->tag('homepage')->get();
Post::query()->withoutCache()->get();

NormCache::flushTag('homepage');
NormCache::withoutCache(fn () => Post::with('comments')->get());
```

`NormCache::withoutCache()` also bypasses caching for eager loads. Writes still invalidate cached data.

## Invalidation

**Invalidate tables changed outside `Cacheable` models**, including `DB::table()`, raw SQL, imports, non-`Cacheable` models, cascades, and triggers. Flushing a tag leaves shared rows cached.

Call these after commit, or inside a Laravel transaction where NormCache queues them until the outer commit (on connections without an event dispatcher, in-transaction calls return `false` — call them after commit instead).

```php
NormCache::invalidateRows(Post::class, [42, 91]);      // Known integer IDs
NormCache::invalidate(Post::class);                    // Unknown IDs or string keys
NormCache::invalidate([Post::class, Comment::class]);  // Multiple tables
NormCache::flushAll();                                 // Unknown tables
```

If a primary key changes, include both the old and new IDs.

## Configuration

NormCache uses Laravel's `cache` Redis connection by default. See [config/normcache.php](config/normcache.php) or publish it with `php artisan vendor:publish --tag=normcache-config`.

For a local Debugbar panel with timings and cache activity, run `composer require --dev fruitcake/laravel-debugbar` and set `NORMCACHE_DEBUGBAR=true`.

<details>
<summary><strong>Which queries are cached?</strong></summary>

NormCache caches full rows from a single table and simple `count()`, `sum()`, and `avg()` queries. Models sharing a table must use the same single-column primary key and key type.

**Automatically bypassed:** partial column selects, joins, subqueries, grouped aggregates, raw predicates/ordering, reads inside Laravel transactions, locking reads, `useWritePdo()`, and explicit replica connections (such as `mysql::read`).

**Use `NormCache::withoutCache()` for:** database views, direct PDO transactions, and queries depending on time, randomness, session state, or row-level security.

</details>

<details>
<summary><strong>Production setup and recovery</strong></summary>

- **Connections:** Keyed by connection name by default. Set the same `normcache_scope` for connections to the same physical database, distinct scopes for separate servers sharing names, and an explicit scope for unnamed connections.
- **Schemas:** On PostgreSQL, qualify `schema.table` if `search_path` has multiple schemas or `$user`. On SQL Server, set `schema` if not `dbo`.
- **SQLite:** Qualify `schema.table` for attached databases. Temporary and in-memory tables bypass caching automatically.
- **Long-running workers:** Active workers observe global flushes and runtime switches within `epoch_refresh_seconds` (default `5`; `0` disables periodic refresh). Table and row invalidations take effect immediately.
- **Redis:** Set `maxmemory` with a `volatile-*` eviction policy to protect version counters. Set `NORMCACHE_SERIALIZER=php` if only some servers have `igbinary`.
- **Outages:** Reads fall back to SQL when Redis is down. After recovery, run `php artisan normcache:flush` — or `php artisan normcache:enable` if an invalidation failure disabled caching.
- **Schema changes:** Completed Laravel migrations flush the cache automatically. After manual schema changes, partial migrations, or schema-only restores, run `php artisan normcache:flush` and restart workers before resuming traffic.

</details>

## License

[MIT](LICENSE)
