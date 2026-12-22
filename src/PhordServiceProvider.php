<?php

namespace Phord\Laravel;

use Illuminate\Contracts\Http\Kernel as HttpKernel;
use Illuminate\Foundation\AliasLoader;
use Illuminate\Routing\ResponseFactory;
use Illuminate\Support\ServiceProvider;
use Laravel\Octane\Events\RequestTerminated;
use Phord\Cache;
use Phord\Channel;
use Phord\Laravel\Cache\PhordStore;
use Phord\Laravel\Facades\BeamSupervisor as BeamSupervisorFacade;
use Phord\Laravel\Facades\Phord as PhordFacade;
use Phord\Laravel\Http\BufferQueuePushes;
use Phord\Laravel\Http\PhordFileResponse;
use Phord\Laravel\Queue\PhordConnector;
use Phord\Process\BeamSupervisor;

/**
 * Registers Phord in a Laravel app. The Channel/Cache resolve from the
 * PhordManager (process-static lifecycle), the `phord` binding backs the facade,
 * and the `phord` cache driver routes Laravel's cache through the BEAM.
 * Auto-discovered via composer `extra.laravel.providers`.
 *
 * (A queue driver will be added here too; the raw clients it builds on already
 * live in phord/core.)
 */
class PhordServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->app->singleton('phord', fn () => new PhordManager());
        $this->app->bind(Channel::class, fn ($app) => $app->make('phord')->channel());
        $this->app->bind(Cache::class, fn ($app) => $app->make('phord')->cache());
        $this->app->bind('phord.processes', fn ($app) => $app->make('phord')->processes());
        $this->app->bind(BeamSupervisor::class, fn ($app) => $app->make('phord')->processes());

        // Register the `phord` cache driver whenever the cache manager is built.
        // Using `resolving` (rather than the Cache facade in boot) re-applies the
        // driver if Octane forgets and rebuilds the manager between requests.
        $this->app->resolving('cache', function ($cacheManager) {
            $cacheManager->extend('phord', function ($app, $config) use ($cacheManager) {
                return $cacheManager->repository(
                    new PhordStore($app->make(Cache::class), $config['prefix'] ?? '')
                );
            });
        });

        // Register the `phord` queue connector the same way (Octane-safe).
        $this->app->resolving('queue', function ($queueManager, $app) {
            $queueManager->addConnector('phord', fn () => new PhordConnector(
                $app->make(Channel::class),
                $app->make('phord')->pushBuffer()
            ));
        });
    }

    public function boot(): void
    {
        $this->registerPushBuffering();

        // response()->phordFile() / phordDownload(): file responses the front
        // sends itself under the worker backend (PhordFileResponse, #46).
        if (! ResponseFactory::hasMacro('phordFile')) {
            ResponseFactory::macro('phordFile', fn ($file, array $headers = []) => PhordFileResponse::file($file, $headers));
            ResponseFactory::macro('phordDownload', fn ($file, ?string $name = null, array $headers = [], string $disposition = 'attachment') => PhordFileResponse::download($file, $name, $headers, $disposition));
        }

        // Global `Phord` alias so app code can call `\Phord::cache()` without a `use`.
        if (! class_exists('Phord', false)) {
            AliasLoader::getInstance()->alias('Phord', PhordFacade::class);
        }

        // Global `BeamSupervisor` alias so app code can call
        // `\BeamSupervisor::start(...)` without a `use` (matches the brief's shape).
        if (! class_exists('BeamSupervisor', false)) {
            AliasLoader::getInstance()->alias('BeamSupervisor', BeamSupervisorFacade::class);
        }
    }

    /**
     * Batched queue pushes (issue #74): every HTTP request is a PushBuffer
     * scope (BufferQueuePushes, outermost global middleware; it only collects
     * for connections with `batch_pushes` on), and the buffer is checked after
     * each Octane request as a safety net (a scope always empties itself).
     */
    private function registerPushBuffering(): void
    {
        $prepend = static function ($kernel): void {
            if (method_exists($kernel, 'prependMiddleware')) {
                $kernel->prependMiddleware(BufferQueuePushes::class);
            }
        };

        if ($this->app->resolved(HttpKernel::class)) {
            $prepend($this->app->make(HttpKernel::class));
        } else {
            $this->app->afterResolving(HttpKernel::class, $prepend);
        }

        if (class_exists(RequestTerminated::class)) {
            $this->app->make('events')->listen(
                RequestTerminated::class,
                fn () => $this->app->make('phord')->pushBuffer()->reset()
            );
        }
    }
}
