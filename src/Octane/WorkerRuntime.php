<?php

namespace Phord\Laravel\Octane;

use Laravel\Octane\ApplicationFactory;
use Laravel\Octane\Contracts\OperationTerminated;
use Laravel\Octane\Events\RequestReceived;
use Laravel\Octane\Listeners\FlushAuthenticationState;
use Laravel\Octane\Listeners\FlushTemporaryContainerInstances;
use Laravel\Octane\RequestContext;
use Laravel\Octane\Worker;
use Phord\Worker\Connection;
use Symfony\Component\HttpFoundation\Exception\RequestExceptionInterface;
use Throwable;

/**
 * Phord worker-mode entry point for a Laravel app running under Laravel Octane.
 *
 * Boots Laravel ONCE, then loops reading requests from the Unix socket
 * (connected back to Elixir's Phord.Backend.Worker) and writing responses. The
 * wire is handled by the framework-agnostic Phord\Worker\Connection; this class
 * is the Laravel bootstrapping around it.
 *
 * ## Worker mode IS Laravel Octane (and why that matters for tenant isolation)
 *
 * Per-request state isolation — flushing auth, the request instance, scoped
 * container instances, session/locale/cookies between requests so user A's data
 * cannot leak to user B on the same warm worker — is provided ENTIRELY by
 * Octane's per-request flush (its RequestReceived / OperationTerminated
 * listeners). Phord does not reimplement it. The practical upshot is a feature:
 * **an app that is safe under Octane is safe under Phord worker mode**, and
 * Octane's "make your app Octane-ready" guidance (scoped bindings, no
 * request-capturing singletons, beware static state) applies verbatim. Phord
 * inherits Octane's footgun surface — no more, no less.
 *
 * Octane wires those flush listeners from `config('octane.listeners')`. With NO
 * published `config/octane.php` this is SAFE: OctaneServiceProvider::register
 * mergeConfigFroms the package's default listener list. The one dangerous case
 * is a PUBLISHED-but-trimmed `config/octane.php` whose `listeners` drop the flush
 * listeners — that silently disables isolation. `assertFlushListenersWired()`
 * below turns that silent-leak case into a loud fail-closed boot error: do NOT
 * trim `octane.listeners`; remove `config/octane.php` to fall back to safe
 * defaults.
 *
 * ## Lifecycle events
 *
 * Fired: WorkerStarting (boot), RequestReceived / RequestHandled /
 * RequestTerminated (each request) and WorkerStopping (when Elixir closes the
 * socket on a clean stop: recycle, restart, shutdown). A worker that is killed
 * (crash, request timeout, or one that does not exit within
 * PHORD_WORKER_STOP_GRACE_MS of the socket closing) gets no WorkerStopping.
 *
 * Not fired: TickReceived / TickTerminated and TaskReceived / TaskTerminated.
 * In Octane only the Swoole server dispatches them (its once-a-second tick timer
 * and its task workers for Octane::concurrently); the FrankenPHP and RoadRunner
 * runtimes do not fire them either. Flush in RequestTerminated or WorkerStopping.
 */
class WorkerRuntime
{
    public static function run(string $basePath, string $socketPath): void
    {
        self::markNotRunningInConsole();

        try {
            $connection = Connection::connect($socketPath);
        } catch (Throwable $e) {
            fwrite(STDERR, 'Phord worker failed to connect to ' . $socketPath . ': ' . $e->getMessage() . "\n");
            exit(1);
        }

        $client = new PhordClient($connection);
        $worker = new Worker(new ApplicationFactory($basePath), $client);

        // Boot Laravel once. WorkerStarting bootstrappers run here, not per request.
        // On failure (bad .env, DB down, ...) report it to Elixir and exit so the
        // supervisor can back off rather than tight-loop silently.
        try {
            $worker->boot();
        } catch (Throwable $e) {
            fwrite(STDERR, 'Phord worker boot failed: ' . $e->getMessage() . "\n");
            $connection->sendBootError($e->getMessage());
            exit(1);
        }

        // Multi-tenant safety: REFUSE TO SERVE if Octane's per-request flush
        // listeners aren't wired (a trimmed published config/octane.php). Verify
        // at boot rather than leak tenant data silently at runtime. Reuses the
        // same boot-error path as a failed boot — fail-closed, like class-not-found.
        if (($missing = self::missingCriticalFlushListeners(
            $worker->application()->make('config')->get('octane.listeners', [])
        )) !== []) {
            $msg = 'Phord worker mode refusing to serve: Octane per-request flush listeners missing ('
                . implode(', ', $missing) . '). This disables tenant isolation. '
                . 'Do not trim octane.listeners; remove config/octane.php to use safe defaults.';
            fwrite(STDERR, $msg . "\n");
            $connection->sendBootError($msg);
            exit(1);
        }

        // Handshake: tell Elixir the worker booted and is ready to serve.
        $connection->sendReady();
        fwrite(STDERR, "Phord Laravel worker booted\n");

        try {
            while (($data = $connection->readRequest()) !== null) {
                // marshalRequest builds the Illuminate request; Worker::handle dispatches
                // it and invokes PhordClient::respond (or ::error) to write the response.
                try {
                    try {
                        [$request, $context] = $client->marshalRequest(new RequestContext($data));
                    } catch (Throwable $e) {
                        // A request we cannot even build (malformed URI, body, ...)
                        // must not take the worker down: answer it and carry on.
                        // `continue` runs the inner finally (cleanup) but not the
                        // outer one: there is no request to terminate.
                        self::respondToMarshalFailure($connection, $e);

                        continue;
                    }

                    $worker->handle($request, $context);
                } finally {
                    // Remove any temp files created for uploaded files (no SAPI to do it),
                    // also when marshalling failed half-way through the upload parse.
                    MultipartParser::cleanup();
                }
            }
        } finally {
            // readRequest() returning null is the clean-shutdown signal: Elixir
            // closed the socket (recycle, restart, app shutdown) and waits for us
            // to exit before it signals the process. Dispatch WorkerStopping so
            // listeners can flush buffers and close handles. It sits in a
            // `finally` so it also runs when the loop dies on an exception (a
            // broken frame, a socket error), as in Octane's FrankenPHP and
            // RoadRunner workers. A listener that throws is reported here
            // rather than thrown, so it cannot mask an exception that ended
            // the loop.
            try {
                $worker->terminate();
            } catch (Throwable $e) {
                fwrite(STDERR, sprintf(
                    "Phord worker: WorkerStopping listener failed: %s: %s in %s:%d\n",
                    $e::class, $e->getMessage(), $e->getFile(), $e->getLine()
                ));
            }
        }
    }

    /**
     * Answer a request that could not be marshalled into an Illuminate request:
     * 400 for what Symfony flags as a bad request (e.g. an invalid URI), 500
     * otherwise. Logged to stderr; the exception text is not sent to the client.
     */
    private static function respondToMarshalFailure(Connection $connection, Throwable $e): void
    {
        fwrite(STDERR, 'Phord worker could not marshal a request: ' . $e::class . ': ' . $e->getMessage() . "\n");

        $status = $e instanceof RequestExceptionInterface ? 400 : 500;
        $text = $status === 400 ? 'Bad Request' : 'Internal Server Error';

        $connection->writeResponse($status, ['content-type' => ['text/plain; charset=UTF-8']], $text);
    }

    /**
     * Tell Laravel this process serves HTTP, so `runningInConsole()` is false.
     *
     * The worker runs under the CLI SAPI, and `Application::runningInConsole()`
     * falls back to `PHP_SAPI === 'cli'` unless APP_RUNNING_IN_CONSOLE is set.
     * Octane's own workers set it in `vendor/laravel/octane/bin/bootstrap.php`;
     * we set it here for the same reason. It must happen before the application
     * is created: the result is cached on the app (`isRunningInConsole`) and
     * the per-request sandbox is a clone of it, so it holds for every request.
     *
     * `$_SERVER` is set as well because Laravel's env repository reads it
     * before `$_ENV`. The value is boolean false, as in Octane: dotenv reads it
     * as "false", and Symfony Process drops false-valued vars, so artisan
     * commands spawned from a request still run as console.
     *
     * The queue worker (Phord\Laravel\Queue\WorkerRuntime) runs jobs with
     * console semantics, like `queue:work`, and does not call this.
     */
    public static function markNotRunningInConsole(): void
    {
        $_ENV['APP_RUNNING_IN_CONSOLE'] = false;
        $_SERVER['APP_RUNNING_IN_CONSOLE'] = false;
    }

    /**
     * Which cross-tenant-critical Octane flush listeners are NOT wired for their
     * events, given the resolved `octane.listeners` config. Empty = safe.
     *
     * Pure + static so it's unit-testable without booting Laravel. The two
     * checked listeners are the isolation-critical ones (verified against
     * laravel/octane v2):
     *   - FlushAuthenticationState         on RequestReceived      → no auth carryover
     *   - FlushTemporaryContainerInstances on OperationTerminated  → no scoped() carryover
     *     (OperationTerminated is an interface RequestTerminated implements, so the
     *      listener fires per request.)
     *
     * Referenced via ::class on Octane's real classes, so a future Octane rename
     * surfaces here (the guard fires, fail-closed) rather than passing silently.
     *
     * @param  array<class-string, list<class-string>>  $listeners  config('octane.listeners')
     * @return list<string>  descriptions of missing listeners (for the boot error)
     */
    public static function missingCriticalFlushListeners(array $listeners): array
    {
        $required = [
            FlushAuthenticationState::class => RequestReceived::class,
            FlushTemporaryContainerInstances::class => OperationTerminated::class,
        ];

        $missing = [];

        foreach ($required as $listener => $event) {
            if (! in_array($listener, $listeners[$event] ?? [], true)) {
                $missing[] = $listener . ' (' . $event . ')';
            }
        }

        return $missing;
    }
}
