<?php

namespace Phord\Laravel\Queue;

use Illuminate\Contracts\Console\Kernel;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Queue\Events\JobAttempted;
use Illuminate\Queue\Events\JobExceptionOccurred;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Queue\Events\JobProcessing;
use Illuminate\Queue\MaxAttemptsExceededException;
use Illuminate\Queue\TimeoutExceededException;
use Illuminate\Queue\Worker;
use Illuminate\Support\Facades\Facade;
use Phord\Queue\WorkerConnection;
use ReflectionProperty;
use Throwable;

/**
 * Phord queue-worker entry point. Boots Laravel ONCE, then loops executing jobs
 * Elixir hands it (Elixir owns the loop — see Phord.Queue.Worker). Laravel never
 * runs `queue:work`; this just executes what it's given via Laravel's own job
 * execution path (PhordJob::fire → CallQueuedHandler).
 *
 * Between jobs it resets exactly what `queue:work` resets, by running Laravel's
 * own `$resetScope` closure (see resolveResetScope()): scoped container
 * instances, resolved facades, log context, per-connection query-duration
 * tracking and the peak-memory counter. Statics and singletons
 * are NOT reset, just as under `queue:work`; Octane's per-request `flush` list
 * and listeners are deliberately not applied either — the reference runtime for
 * a queued job is `queue:work`, not Octane. Apps reset their own job state with
 * Laravel's standard hooks (Queue::before / JobProcessing). See
 * docs/design-records/queue-retry-semantics.md §11.
 *
 * It DOES dispatch Laravel's queue lifecycle events around each job
 * (JobProcessing / JobProcessed / JobExceptionOccurred / JobAttempted), because
 * replacing Illuminate\Queue\Worker also replaces the only thing that emits
 * them — and a wide slice of the ecosystem (Horizon, Telescope, metrics and
 * OTel exporters that flush per job) is wired to those events, not to the queue
 * driver. See docs/design-records/queue-retry-semantics.md §10.
 */
class WorkerRuntime
{
    /**
     * The most recent run, as [jobId, ?Throwable it threw], kept until the next
     * one. A `fail` instruction for that same job is its immediate follow-up:
     * it hands failed() / JobFailed the ORIGINAL exception — exactly what
     * Illuminate\Queue\Worker::failJob passes on the exception path — and runs
     * in that job's scope. Any other fail instruction (a crashed/timed-out
     * worker's job, a lease the sweep expired) gets a per-job reset first.
     *
     * @var array{0: string, 1: Throwable|null}|null
     */
    private static ?array $lastRun = null;

    public static function run(string $basePath, string $socketPath): void
    {
        try {
            $connection = WorkerConnection::connect($socketPath);
        } catch (Throwable $e) {
            fwrite(STDERR, 'Phord queue worker failed to connect to ' . $socketPath . ': ' . $e->getMessage() . "\n");
            exit(1);
        }

        try {
            $app = require $basePath . '/bootstrap/app.php';
            $app->make(Kernel::class)->bootstrap();
        } catch (Throwable $e) {
            fwrite(STDERR, 'Phord queue worker boot failed: ' . $e->getMessage() . "\n");
            $connection->sendBootError($e->getMessage());
            exit(1);
        }

        $resetScope = self::resolveResetScope($app);

        // "fail": this runtime understands Elixir's terminal-failure instruction
        // (see failJob below); Elixir never sends one to a worker that didn't say so.
        $connection->sendReady(['fail']);
        fwrite(STDERR, "Phord queue worker booted\n");

        while (($job = $connection->readJob()) !== null) {
            // A fail instruction belongs to the job that just ran (or to one
            // whose worker died), not a new one: handle it BEFORE the per-job
            // reset, so failed()/JobFailed see that job's scope and log context
            // and its retained exception — as in Worker::process, where failJob()
            // runs inside the same job's processing, before the next resetScope.
            if ($job['action'] === 'fail') {
                if ((self::$lastRun[0] ?? null) !== $job['job_id']) {
                    // Not the follow-up of the run just before: give it a clean
                    // scope, as for any job.
                    self::resetScope($resetScope);
                }

                $connection->writeFailResult($job['job_id'], self::failJob($app, $job), 'ready');

                continue;
            }

            self::resetScope($resetScope);
            [$outcome, $error, $releaseDelay, $errorClass] = self::execute($app, $job);
            // Safety net: bulk() scopes inside the job have emptied themselves.
            self::pushBuffer($app)->reset();
            // Drain is honored by Elixir; the signal exists in the protocol but
            // nothing triggers draining from the PHP side yet → always "ready".
            $connection->writeResult($job['job_id'], $outcome, $error, $releaseDelay, 'ready', $errorClass);
        }
    }

    /**
     * Run one job via Laravel's execution path. Returns [outcome, error,
     * releaseDelay, errorClass]. `errorClass` is the exception's class name on
     * the exception/manual-fail paths (for the indexed exception_class column —
     * docs/design-records/job-filters.md), null otherwise.
     *
     * CallQueuedHandler does NOT catch the job's exception, so the four outcomes
     * are distinguishable after fire():
     *   - throw            → "exception" (Elixir: count exception, apply $backoff)
     *   - manual fail()    → "failed"    (terminal; failed() already ran in-process)
     *   - manual release() → "released"  (Elixir: use the release delay)
     *   - otherwise        → "success"   (deleted/acked)
     *
     * @return array{0: string, 1: string|null, 2: int|null, 3: string|null}
     */
    private static function execute($app, array $job): array
    {
        $phordJob = new PhordJob($app, 'phord', $job['queue'], $job['job_id'], $job['payload'], $job['attempts'] ?? 1);
        $exceptionOccurred = false;
        self::$lastRun = [$job['job_id'], null];

        try {
            self::dispatch($app, new JobProcessing('phord', $phordJob));

            // Deliberately NOT a PushBuffer scope (issue #74): pushes made
            // while a job runs go at once, even on a `batch_pushes`
            // connection. CallQueuedHandler does its success bookkeeping
            // inside fire() — unique lock released, chain continuation
            // dispatched, Bus batch recordSuccessfulJob/then/finally — so a
            // flush after fire() could fail after the job was already
            // recorded as succeeded, and the retry would double-count it. A
            // direct push that fails throws inside handle(), before any of it.
            $phordJob->fire();

            // Fires for every non-throwing outcome, including manual fail() and
            // release() — matching Worker::process, where neither throws and so
            // both still reach raiseAfterJobEvent().
            self::dispatch($app, new JobProcessed('phord', $phordJob));

            if ($phordJob->hasFailed()) {
                return ['failed', $phordJob->failError(), null, $phordJob->failErrorClass()];
            }

            if ($phordJob->isReleased()) {
                return ['released', null, $phordJob->releaseDelay(), null];
            }

            return ['success', null, null, null];
        } catch (Throwable $e) {
            $exceptionOccurred = true;
            self::$lastRun = [$job['job_id'], $e];

            self::dispatch($app, new JobExceptionOccurred('phord', $phordJob, $e));

            // fail() then throw (Laravel's FailOnException middleware, or
            // `$this->fail($e); throw $e;`): the job already failed in-run —
            // failed() and JobFailed have fired. Report "failed" so Elixir
            // fails it now without retrying and without a second fail(), like
            // Worker::handleJobException's `if (! $job->hasFailed())` guard.
            if ($phordJob->hasFailed()) {
                return ['failed', $phordJob->failError() ?? $e->getMessage(), null, $phordJob->failErrorClass() ?? $e::class];
            }

            return ['exception', $e->getMessage(), null, $e::class];
        } finally {
            self::dispatch($app, new JobAttempted('phord', $phordJob, $exceptionOccurred));
        }
    }

    private static function pushBuffer($app): PushBuffer
    {
        return $app->make('phord')->pushBuffer();
    }

    /**
     * The per-job reset `queue:work` runs: the `$resetScope` closure Laravel's
     * QueueServiceProvider::registerWorker() hands Illuminate\Queue\Worker, which
     * `daemon()` calls before every job it pulls. We reuse Laravel's OWN closure
     * (read off the `queue.worker` singleton, whose construction has no side
     * effects) so the reset follows whatever the installed Laravel version does.
     * Only if that is unavailable do we fall back to fallbackResetScope().
     */
    private static function resolveResetScope($app): callable
    {
        try {
            // Reflection, not Closure::call — closures made in a static method
            // are static and can't be rebound to $worker.
            $worker = $app->make('queue.worker');
            $closure = property_exists($worker, 'resetScope')
                ? (new ReflectionProperty($worker, 'resetScope'))->getValue($worker)
                : null;

            if (is_callable($closure)) {
                return $closure;
            }
        } catch (Throwable $e) {
            fwrite(STDERR, 'Phord queue worker: using built-in per-job reset (' . $e->getMessage() . ")\n");
        }

        return fn () => self::fallbackResetScope($app);
    }

    /**
     * Copy of QueueServiceProvider's `$resetScope` closure as of Laravel 13.48
     * (the 13.16 closure plus the opt-in sticky-connection flush). Keep in step
     * with Laravel; it only runs when the real closure can't be obtained.
     */
    private static function fallbackResetScope($app): void
    {
        $log = $app['log'];

        if (method_exists($log, 'flushSharedContext')) {
            $log->flushSharedContext();
        }

        if (method_exists($log, 'withoutContext')) {
            $log->withoutContext();
        }

        if (method_exists($app['db'], 'getConnections')) {
            $flushSticky = property_exists(Worker::class, 'flushStickyConnections')
                && Worker::$flushStickyConnections;

            foreach ($app['db']->getConnections() as $connection) {
                $connection->resetTotalQueryDuration();
                $connection->allowQueryDurationHandlersToRunAgain();

                if ($flushSticky) {
                    $connection->forgetRecordModificationState();
                }
            }
        }

        $app->forgetScopedInstances();

        Facade::clearResolvedInstances();

        memory_reset_peak_usage();
    }

    /**
     * Run the per-job reset before a job, at the point `daemon()` runs it, so
     * even scoped instances resolved during boot don't reach the first job.
     *
     * A throw is logged and swallowed: the job has already been handed over by
     * readJob(), so letting it escape would kill the process mid-attempt (spending
     * the attempt), and a persistent failure would crash-loop the worker.
     */
    private static function resetScope(callable $resetScope): void
    {
        try {
            $resetScope();
        } catch (Throwable $e) {
            fwrite(STDERR, 'Phord queue worker: per-job reset failed: ' . $e->getMessage() . "\n");
        }
    }

    /**
     * Elixir decided this job is TERMINALLY failed — its tries / maxExceptions /
     * retryUntil are exhausted, it timed out, or its worker died — so do what
     * Illuminate\Queue\Worker::failJob does: `$job->fail($e)`, which runs the
     * job's failed() callback and dispatches JobFailed (in a finally). The job
     * itself is NOT run. Returns the message of anything that threw, else null.
     *
     * `$e` mirrors what Laravel's Worker would pass on the same path
     * (docs/design-records/queue-retry-semantics.md §12):
     *   - "exception" → the original exception from the run just before (or,
     *                   if this process didn't run it, a RemoteJobException
     *                   carrying the recorded message and class)
     *   - "timeout"   → TimeoutExceededException
     *   - otherwise   → MaxAttemptsExceededException (release path exhausted,
     *                   worker crashed, lease expired)
     *
     * Elixir delivers this at most once and never retries it, so a throwing
     * failed() callback or listener is reported, not looped on.
     */
    private static function failJob($app, array $job): ?string
    {
        $phordJob = new PhordJob($app, 'phord', $job['queue'], $job['job_id'], $job['payload'], $job['attempts'] ?? 1);
        [$lastJobId, $lastException] = self::$lastRun ?? [null, null];
        self::$lastRun = null;

        try {
            $e = match (true) {
                $job['reason'] === 'exception' && $lastJobId === $job['job_id'] && $lastException !== null => $lastException,
                // The original object is gone (not this process's last run):
                // rebuild one carrying the message and class Elixir recorded.
                $job['reason'] === 'exception' => RemoteJobException::from($job['error'], $job['error_class']),
                $job['reason'] === 'timeout' => TimeoutExceededException::forJob($phordJob),
                default => MaxAttemptsExceededException::forJob($phordJob),
            };

            $phordJob->fail($e);

            return null;
        } catch (Throwable $t) {
            fwrite(STDERR, 'Phord queue worker: failing job ' . $job['job_id'] . ' threw: ' . $t->getMessage() . "\n");

            return $t->getMessage();
        }
    }

    /**
     * Dispatch one queue lifecycle event, swallowing anything a listener throws.
     *
     * DELIBERATE DIVERGENCE from Illuminate\Queue\Worker, which lets a listener's
     * exception escape into its own catch and be handled as if the *job* had
     * failed. Here Elixir acks or retries purely on the outcome this method's
     * caller returns, so a throwing listener would not merely be logged — it
     * would turn a completed job into `exception` and have it run a second time.
     * Losing a listener's side effect is the cheaper failure; duplicate execution
     * of an already-committed job is not.
     *
     * JobFailed is absent on purpose: Illuminate\Queue\Jobs\Job::fail() dispatches
     * it itself (in a finally) — in-run for a manual fail(), and from failJob()
     * for an Elixir-decided terminal failure — so dispatching it here would
     * double it.
     */
    private static function dispatch($app, object $event): void
    {
        try {
            $app->make(Dispatcher::class)->dispatch($event);
        } catch (Throwable $e) {
            fwrite(STDERR, 'Phord queue worker: a listener for ' . $event::class . ' threw: ' . $e->getMessage() . "\n");
        }
    }
}
