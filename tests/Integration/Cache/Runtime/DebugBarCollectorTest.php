<?php

namespace NormCache\Tests\Integration\Cache\Runtime;

use DebugBar\DataCollector\TimeDataCollector;
use Illuminate\Support\Facades\DB;
use NormCache\Debug\DebugBarCollector;
use NormCache\Support\QueryObserver;
use NormCache\Tests\Fixtures\Models\Author;
use NormCache\Tests\Fixtures\Models\RawPost;
use NormCache\Tests\TestCase;
use NormCache\Values\CacheConfig;

final class DebugBarCollectorTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        if (!class_exists(TimeDataCollector::class)) {
            require_once dirname(__DIR__, 4) . '/stubs/DebugBar.stub.php';
        }
    }

    public function test_debugbar_collector_records_operations_and_reuses_registration_across_scopes(): void
    {
        $debugbar = new class
        {
            /** @var array<string, object> */
            private array $collectors = [];

            public int $addCalls = 0;

            public function isEnabled(): bool
            {
                return true;
            }

            public function hasCollector(string $name): bool
            {
                return isset($this->collectors[$name]);
            }

            public function getCollector(string $name): object
            {
                return $this->collectors[$name];
            }

            public function addCollector(object $collector): void
            {
                $name = $collector->getName();
                if (isset($this->collectors[$name])) {
                    throw new \RuntimeException("'{$name}' is already a registered collector");
                }

                $this->addCalls++;
                $this->collectors[$name] = $collector;
            }
        };

        $author = Author::query()->create(['name' => 'Author']);
        $postId = (int) RawPost::query()->toBase()->insertGetId([
            'title' => 'Panel',
            'views' => 0,
            'published' => true,
            'author_id' => $author->getKey(),
            'created_at' => now(),
            'updated_at' => now(),
        ]);

        $originalConfig = $this->app->make(CacheConfig::class);
        $this->app->instance('debugbar', $debugbar);
        $this->app->instance(CacheConfig::class, CacheConfig::fromArray([
            ...config('normcache'),
            'events' => false,
            'debugbar' => true,
        ]));
        $this->app->forgetScopedInstances();

        try {
            $firstObserver = $this->app->make(QueryObserver::class);
            $this->assertTrue($firstObserver->observing());
            $this->assertSame(1, $debugbar->addCalls);

            RawPost::query()->toBase()->where('id', $postId)->first();
            RawPost::query()->toBase()->where('id', $postId)->first();
            RawPost::query()->toBase()->where('id', $postId)->withoutCache()->first();
            RawPost::query()->toBase()->where('id', $postId)->update(['title' => 'Updated']);

            // Simulate a second Octane request / container scope against the same singleton debugbar.
            $this->app->forgetScopedInstances();
            $secondObserver = $this->app->make(QueryObserver::class);
            $this->assertNotSame($firstObserver, $secondObserver);
            $this->assertTrue($secondObserver->observing());
            $this->assertSame(1, $debugbar->addCalls);

            RawPost::query()->toBase()->where('id', $postId)->first();

            $collector = $debugbar->getCollector('normcache');
            $this->assertInstanceOf(DebugBarCollector::class, $collector);
            $collected = $collector->collect();
            $this->assertCount(5, $collected['measures']);
            $this->assertStringStartsWith('5 ops / ', $collected['summary']);
            $this->assertArrayHasKey('NormCache', $collector->getWidgets());
            $this->assertArrayHasKey('NormCache:badge', $collector->getWidgets());
        } finally {
            $this->app->instance(CacheConfig::class, $originalConfig);
            $this->app->forgetInstance('debugbar');
            $this->app->forgetScopedInstances();
        }
    }

    public function test_disabled_debugbar_does_not_register_collector(): void
    {
        $debugbar = new class
        {
            public int $addCalls = 0;

            public function isEnabled(): bool
            {
                return false;
            }

            public function addCollector(object $collector): void
            {
                $this->addCalls++;
            }
        };

        $originalConfig = $this->app->make(CacheConfig::class);
        $this->app->instance('debugbar', $debugbar);
        $this->app->instance(CacheConfig::class, CacheConfig::fromArray([
            ...config('normcache'),
            'events' => false,
            'debugbar' => true,
        ]));
        $this->app->forgetScopedInstances();

        try {
            $observer = $this->app->make(QueryObserver::class);
            $this->assertFalse($observer->observing());
            $this->assertSame(0, $debugbar->addCalls);
            $this->assertSame(0, DB::table('posts')->count());
        } finally {
            $this->app->instance(CacheConfig::class, $originalConfig);
            $this->app->forgetInstance('debugbar');
            $this->app->forgetScopedInstances();
        }
    }
}
