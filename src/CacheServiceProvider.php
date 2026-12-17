<?php

namespace NormCache;

use DebugBar\DataCollector\TimeDataCollector;
use Illuminate\Database\Connection;
use Illuminate\Database\Events\ConnectionEstablished;
use Illuminate\Database\Events\MigrationsEnded;
use Illuminate\Database\Events\TransactionBeginning;
use Illuminate\Database\Events\TransactionCommitted;
use Illuminate\Database\Events\TransactionCommitting;
use Illuminate\Database\Events\TransactionRolledBack;
use Illuminate\Queue\Events\JobExceptionOccurred;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\ServiceProvider;
use NormCache\Cache\BuildLeaseCoordinator;
use NormCache\Cache\CacheRuntime;
use NormCache\Cache\CacheStateResolver;
use NormCache\Cache\Engine;
use NormCache\Cache\PendingInvalidations;
use NormCache\Cache\QueryEntryRepository;
use NormCache\Cache\RowRepairer;
use NormCache\Console\DisableCommand;
use NormCache\Console\EnableCommand;
use NormCache\Console\FlushCommand;
use NormCache\Debug\DebugBarCollector;
use NormCache\Payload\MembershipCodec;
use NormCache\Payload\RowCodec;
use NormCache\Planning\MutationKeyExtractor;
use NormCache\Planning\QueryPlanner;
use NormCache\Planning\TableIdentityResolver;
use NormCache\Support\CacheKeyBuilder;
use NormCache\Support\CacheSerializer;
use NormCache\Support\FailureReporter;
use NormCache\Support\QueryIdentity;
use NormCache\Support\QueryObserver;
use NormCache\Support\RedisStore;
use NormCache\Values\CacheConfig;

final class CacheServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__ . '/../config/normcache.php', 'normcache');

        $this->app->singleton(CacheConfig::class, fn() => CacheConfig::fromArray(
            $this->app['config']->get('normcache'),
        ));
        $this->app->singleton(CacheKeyBuilder::class, fn($app) => new CacheKeyBuilder(
            $app->make(CacheConfig::class)->keyPrefix,
        ));
        $this->app->singleton(RedisStore::class);
        $this->app->singleton(CacheSerializer::class, fn($app) => new CacheSerializer(
            $app->make(CacheConfig::class)->serializer,
        ));
        $this->app->singleton(RowCodec::class);
        $this->app->singleton(MembershipCodec::class);
        $this->app->singleton(QueryIdentity::class);
        $this->app->singleton(TableIdentityResolver::class);
        $this->app->singleton(QueryPlanner::class);
        $this->app->singleton(MutationKeyExtractor::class);
        $this->app->singleton(PendingInvalidations::class);

        $this->app->scoped(FailureReporter::class);
        $this->app->scoped(QueryObserver::class, function ($app): QueryObserver {
            $config = $app->make(CacheConfig::class);
            $collector = null;

            if ($config->debugbar && $app->bound('debugbar') && class_exists(TimeDataCollector::class)) {
                $debugbar = $app->make('debugbar');

                if (is_object($debugbar) && (!method_exists($debugbar, 'isEnabled') || $debugbar->isEnabled())) {
                    if (method_exists($debugbar, 'hasCollector') && $debugbar->hasCollector('normcache')) {
                        $existing = $debugbar->getCollector('normcache');
                        if ($existing instanceof DebugBarCollector) {
                            $collector = $existing;
                        }
                    } else {
                        $collector = new DebugBarCollector;
                        $debugbar->addCollector($collector);
                    }
                }
            }

            return new QueryObserver($config, $collector, $app->make(FailureReporter::class));
        });

        $this->app->scoped(CacheRuntime::class);
        $this->app->scoped(CacheStateResolver::class);
        $this->app->scoped(BuildLeaseCoordinator::class);
        $this->app->scoped(QueryEntryRepository::class);
        $this->app->scoped(RowRepairer::class);
        $this->app->scoped(Invalidator::class);
        $this->app->afterResolving(Invalidator::class, function (Invalidator $invalidator): void {
            $invalidator->reconcileAllOrphaned();
        });

        $this->app->scoped(Engine::class);
        $this->app->scoped(CacheManager::class);
        $this->app->alias(CacheManager::class, 'normcache');
    }

    public function boot(): void
    {
        /** @var \WeakMap<Connection, true> $registeredConnections */
        $registeredConnections = new \WeakMap;
        $registerBeforeTransaction = function (Connection $connection) use ($registeredConnections): void {
            if (isset($registeredConnections[$connection])) {
                return;
            }

            $registeredConnections[$connection] = true;
            $connection->beforeStartingTransaction(function (Connection $connection): void {
                $this->app->make(Invalidator::class)->reconcileOrphaned($connection);
            });
        };

        foreach (DB::getFacadeRoot()->getConnections() as $connection) {
            $registerBeforeTransaction($connection);
        }

        Event::listen(ConnectionEstablished::class, function (ConnectionEstablished $event) use ($registerBeforeTransaction): void {
            $registerBeforeTransaction($event->connection);
        });

        Event::listen(TransactionCommitting::class, function (TransactionCommitting $event): void {
            $this->app->make(Invalidator::class)->committing($event->connection);
        });

        Event::listen(TransactionBeginning::class, function (TransactionBeginning $event): void {
            $connection = $event->connection;

            try {
                // Laravel can run callbacks for another handle sharing the same connection name.
                $connection->afterCommit(function () use ($connection): void {
                    $this->app->make(Invalidator::class)->reconcileOrphaned($connection);
                });
            } catch (\Throwable $exception) {
                $this->app->make(FailureReporter::class)->cacheUnavailable($exception);
            }
        });

        Event::listen(TransactionCommitted::class, function (TransactionCommitted $event): void {
            if ($event->connection->transactionLevel() === 0) {
                $this->app->make(Invalidator::class)->commit($event->connection);
            }
        });

        Event::listen(TransactionRolledBack::class, function (TransactionRolledBack $event): void {
            if ($event->connection->transactionLevel() === 0) {
                $this->app->make(Invalidator::class)->rollback($event->connection);
            }
        });

        Event::listen(MigrationsEnded::class, function (MigrationsEnded $event): void {
            if (!($event->options['pretend'] ?? false)) {
                $this->app->make(CacheManager::class)->flushAll();
            }
        });

        $reconcile = function (): void {
            $pending = $this->app->make(PendingInvalidations::class);
            if ($pending->connections !== []) {
                $this->app->make(Invalidator::class)->reconcileAllOrphaned();
            }
        };
        $this->app->terminating($reconcile);
        Event::listen(JobProcessed::class, $reconcile);
        Event::listen(JobExceptionOccurred::class, $reconcile);

        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__ . '/../config/normcache.php' => config_path('normcache.php'),
            ], 'normcache-config');

            $this->commands([FlushCommand::class, DisableCommand::class, EnableCommand::class]);
        }
    }
}
