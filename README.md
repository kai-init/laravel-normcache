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

Add `Cacheable` to each model you want to cache.

```php
use Illuminate\Database\Eloquent\Model;
use NormCache\Traits\Cacheable;

class Post extends Model
{
    use Cacheable;
}
```

## Usage

Use Eloquent as usual. Override the query lifetime in seconds, group results by tag, or bypass caching when needed.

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

The callback bypasses caching for eager loads too. Writes still invalidate cached data.

## Invalidation

**Invalidate every table changed by direct writes**, including `DB::table()`, raw SQL, imports, and models without `Cacheable`. Include changes from **cascades and triggers**, even when Eloquent initiated the write. Flushing a tag leaves shared rows cached.

Call the appropriate method after commit. Inside a Laravel transaction, NormCache queues row and table invalidations until the outer transaction commits.

```php
NormCache::invalidateRows(Post::class, [42, 91]);      // All changed integer IDs are known
NormCache::invalidate(Post::class);                    // IDs are unknown or use string keys
NormCache::invalidate([Post::class, Comment::class]);  // Multiple tables changed
NormCache::flushAll();                                 // Affected tables are unknown
```

If a primary key changes, include both the old and new IDs.

## Configuration

NormCache uses Laravel's `cache` Redis connection by default. See [all settings](config/normcache.php) or publish them with `php artisan vendor:publish --tag=normcache-config`.

For a Debugbar panel with timings and cache activity, run `composer require --dev fruitcake/laravel-debugbar` and set `NORMCACHE_DEBUGBAR=true`.

<details>
<summary><strong>Which queries are cached?</strong></summary>

NormCache caches full rows from a single table and simple `count()`, `sum()` and `avg()` results. Models sharing a table must use the same single-column primary key and key type.

**NormCache automatically bypasses the cache** for partial column selections, joins, subqueries, grouped aggregates and raw filters or ordering. Reads inside Laravel transactions, locking reads and `useWritePdo()` also bypass the cache.

**Use `NormCache::withoutCache()`** for database views, direct PDO transactions and queries whose results depend on time, randomness, session state or database permissions, including row-level security.

</details>

<details>
<summary><strong>Production setup and recovery</strong></summary>

- **Database connections.** NormCache uses the connection name by default. If multiple connections access the same database, give them the same `normcache_scope`. Unnamed connections also need this setting.
- **Schemas.** On PostgreSQL, use `schema.table` when the search path includes multiple schemas or `$user`. On SQL Server, set `schema` if the default differs from `dbo`.
- **SQLite.** Use `schema.table` for attached databases to avoid ambiguity. NormCache checks the live connection for unqualified tables and bypasses caching for temporary or in-memory tables.
- **Long-running workers.** Other active workers can take up to `epoch_refresh_seconds` (5 seconds by default) to observe a global flush or a cache switch. Setting this to `0` disables periodic refresh within the current scope. Table and row invalidations take effect independently of this interval.
- **Redis.** Set a memory limit and use a `volatile-*` eviction policy to protect version counters. Set `NORMCACHE_SERIALIZER=php` if only some servers have `igbinary`.
- **Outages.** Reads fall back to SQL when Redis is unreachable. If a writer loses access, other servers may serve stale data. After recovery, run `php artisan normcache:flush`. If an invalidation failure disabled caching, run `php artisan normcache:enable` instead.
- **Schema changes.** Laravel migrations flush the cache automatically. After manual schema changes, flush the cache and restart long-running workers.

</details>

## License

[MIT](LICENSE)
