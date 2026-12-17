<?php

namespace NormCache\Tests\Integration\Cache\Runtime;

use Illuminate\Database\Events\QueryExecuted;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use NormCache\Cache\CacheRuntime;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\RedisScripts;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class RuntimeRefreshTest extends TestCase
{
    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);

        $app['config']->set('normcache.epoch_refresh_seconds', 1);
    }

    protected function setUp(): void
    {
        parent::setUp();

        Author::query()->toBase()->insert(['id' => 1, 'name' => 'Author']);
        RawPost::query()->toBase()->insert([
            'id' => 1,
            'title' => 'Before',
            'views' => 0,
            'published' => true,
            'author_id' => 1,
            'created_at' => now(),
            'updated_at' => now(),
        ]);
    }

    public function test_external_disable_reaches_a_live_scope_after_the_refresh_interval(): void
    {
        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;

        $this->assertSame('Before', $read());
        $this->assertSame('Before', $read());

        // Simulates another process disabling the cache without touching this scope.
        $this->cacheStore()->setRawForever($this->cacheKeys()->disabled(), '1');
        DB::connection()->getPdo()->exec("update posts set title = 'Changed' where id = 1");
        $this->expireRuntimeState();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $actual = $read();
        DB::disableQueryLog();

        $this->assertSame('Changed', $actual);
        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_external_enable_reaches_a_disabled_live_scope_after_the_refresh_interval(): void
    {
        $disabledKey = $this->cacheKeys()->disabled();
        $epochKey = $this->cacheKeys()->epoch();
        $read = fn() => RawPost::query()->toBase()->where('id', 1)->first()?->title;

        $this->cacheStore()->setRawForever($disabledKey, '1');

        // Establish a live scope that has memoized the disabled state.
        $this->assertSame('Before', $read());

        $this->cacheStore()->enableCache($epochKey, $disabledKey);
        $this->expireRuntimeState();

        DB::flushQueryLog();
        DB::enableQueryLog();
        $this->assertSame('Before', $read());
        $this->assertSame('Before', $read());
        DB::disableQueryLog();

        $this->assertCount(1, DB::getQueryLog());
    }

    public function test_external_disable_stops_live_scope_invalidation_after_the_refresh_interval(): void
    {
        RawPost::query()->toBase()->where('id', 1)->first();

        $versionKey = $this->cacheKeys()->version($this->postsTable());
        $before = $this->cacheStore()->getRaw($versionKey) ?? '0';

        // Simulates another process disabling the cache after this scope memoized "enabled".
        $this->cacheStore()->setRawForever($this->cacheKeys()->disabled(), '1');
        $this->expireRuntimeState();

        RawPost::query()->toBase()->where('id', 1)->update(['title' => 'After']);

        $this->assertSame($before, $this->cacheStore()->getRaw($versionKey) ?? '0');
    }

    #[DataProvider('readsThatCrossRuntimeRefresh')]
    public function test_a_read_bypasses_a_disable_discovered_during_the_fetch(string $shape, bool $forget): void
    {
        if (config('database.redis.client') !== 'predis') {
            $this->markTestSkipped('The Predis command event observes both Lua execution paths.');
        }

        if ($shape === 'overlay' || $shape === 'wide') {
            Author::insert(array_map(
                static fn(int $id): array => ['id' => $id, 'name' => 'Author'],
                range(1000000000, $shape === 'overlay' ? 1000000099 : 1000000256),
            ));
        }

        $read = match ($shape) {
            'direct' => fn() => RawPost::query()->toBase()->where('id', 1)->first()->title,
            'scalar' => fn() => Author::where('name', 'Author')->count(),
            'tagged' => fn() => Author::orderBy('id')->tag('runtime-refresh')->get()->first()->name,
            default => fn() => Author::orderBy('id')->get()->first()->name,
        };

        $before = match ($shape) {
            'direct' => 'Before',
            'scalar' => 1,
            default => 'Author',
        };
        if ($shape === 'cold') {
            $this->assertSame('Before', RawPost::findOrFail(1)->title);
        } else {
            $this->assertSame($before, $read());
            $this->assertWarmCacheHit($read);
        }
        if ($shape === 'overlay' || $shape === 'wide') {
            $this->assertCount($shape === 'overlay' ? 1 : 0, $this->cacheQueryKeysWithField('r'));
        }

        $script = RedisScripts::get($shape === 'direct' ? 'fetch_row' : 'fetch_table_query');
        $disabled = false;
        $redis = Redis::connection('normcache-test');
        $redis->setEventDispatcher($this->app->make('events'));
        $redis->listen(function (CommandExecuted $event) use ($shape, $script, $forget, &$disabled): void {
            if ($disabled || !in_array($event->parameters[0] ?? null, [sha1($script), $script], true)) {
                return;
            }

            $disabled = true;
            if ($forget) {
                $this->assertTrue($this->cacheManager()->disableCache());
            } else {
                $this->cacheStore()->setRawForever($this->cacheKeys()->disabled(), '1');
                $this->expireRuntimeState();
            }
            DB::connection()->getPdo()->exec($shape === 'direct'
                ? "update posts set title = 'After' where id = 1"
                : "update authors set name = 'After' where id = 1");
        });

        DB::flushQueryLog();
        DB::enableQueryLog();
        try {
            $this->assertSame($shape === 'scalar' ? 0 : 'After', $read());
            $this->assertTrue($disabled);
            $this->assertCount(1, DB::getQueryLog());
            $this->assertSame([], $this->cacheKeysMatching(':build:'));
            if ($shape === 'cold') {
                $this->assertSame([], $this->cacheQueryKeysWithField('m'));
            }
        } finally {
            $redis->unsetEventDispatcher();
            DB::disableQueryLog();
        }
    }

    public static function readsThatCrossRuntimeRefresh(): array
    {
        return [
            'direct PK' => ['direct', false],
            'inline membership' => ['inline', false],
            'overlay' => ['overlay', false],
            'wide membership' => ['wide', false],
            'tagged membership' => ['tagged', false],
            'scalar' => ['scalar', false],
            'cold with embedded lease' => ['cold', false],
            'inline membership after local disable' => ['inline', true],
            'scalar after local disable' => ['scalar', true],
        ];
    }

    public function test_a_disable_during_repair_discards_the_partially_cached_result(): void
    {
        $query = fn() => Author::orderBy('id')->get();
        $query();

        $rowKey = $this->cacheKeysMatching(':r:g')[0];
        $this->deleteCacheKeys($rowKey);
        $disabled = false;
        DB::listen(function (QueryExecuted $event) use (&$disabled): void {
            if (!$disabled && str_contains(strtolower($event->sql), ' in (')) {
                $disabled = true;
                $this->assertTrue($this->cacheManager()->disableCache());
                DB::connection()->getPdo()->exec("update authors set name = 'After' where id = 1");
            }
        });

        $this->assertSame('After', $query()->first()->name);
        $this->assertTrue($disabled);
        $this->assertNull($this->cacheStore()->getRaw($rowKey));
        $this->assertSame([], $this->cacheKeysMatching(':build:'));
    }

    private function expireRuntimeState(): void
    {
        (new \ReflectionProperty(CacheRuntime::class, 'epochReadAt'))
            ->setValue($this->app->make(CacheRuntime::class), microtime(true) - 2);
    }

    private function postsTable()
    {
        $table = $this->app->make(TableIdentityResolver::class)
            ->resolve(DB::connection(), 'posts');
        $this->assertNotNull($table);

        return $table;
    }
}
