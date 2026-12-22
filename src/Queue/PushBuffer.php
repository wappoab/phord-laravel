<?php

namespace Phord\Laravel\Queue;

use Closure;
use Phord\Queue\Client;
use Phord\Queue\PartialPushException;
use Throwable;

/**
 * Collects queue pushes and sends them to the BEAM in one `queue.push_batch`
 * call (issue #74; docs/design-records/queue-postgres.md §4b).
 *
 * A *scope* is a stretch of code whose pushes are collected: an HTTP request
 * (BufferQueuePushes middleware) or a bulk() call. (A job run in the queue
 * worker is not one: CallQueuedHandler records a job's success inside fire(),
 * so a flush after it could fail after the success was recorded.) Scopes nest as a stack of frames; a push goes to the innermost one and
 * every scope flushes its own frame when it ends. Whether a push is collected
 * at all is the queue's call (PhordQueue): an opt-in connection collects in any
 * scope, any connection collects inside its own bulk().
 *
 * Failure semantics:
 *   - A flush that fails throws QueuePushException out of the scope — where
 *     the code that ran the scope (the middleware, bulk()) would have seen the
 *     old per-push exception. Atomicity holds **per call** only: one call
 *     carries at most MAX_BATCH jobs and is stored all or nothing; a bigger
 *     flush makes several calls, and when a later one fails the earlier ones
 *     stay stored. (Against a runtime without queue.push_batch the client
 *     pushes job by job and nothing is atomic — Phord\Queue\Client.)
 *   - A request scope whose body throws still flushes what it collected
 *     (those pushes had happened before the throw, as they would have without
 *     batching) and rethrows the body's exception; if that flush fails too,
 *     it is reported (report()) and the body's exception is thrown. A bulk()
 *     scope (`$all`) whose body throws — e.g. job 3's payload cannot be built
 *     — DISCARDS what it collected: bulk() then pushes none of its jobs. Exception: an after_commit job
 *     of the bulk is not collected until its transaction commits — jobs
 *     registered before the throw are still pushed at commit if the caller
 *     catches the exception and commits.
 *   - The frame is popped in every case, so no collected push outlives its
 *     scope (no leak across Octane requests or queue jobs); reset() is a
 *     safety net for a scope that never ended.
 *
 * One instance per PHP process (PhordManager), shared by every `phord`
 * connection, so the middleware and the queues see the same scopes even when
 * Octane rebuilds the container per request.
 */
class PushBuffer
{
    /**
     * Most jobs sent in one call; a bigger flush makes several calls, and
     * only each call is atomic.
     */
    public const MAX_BATCH = 500;

    /** @var list<array{all: bool, entries: list<array{client: Client, params: array<string, mixed>, pending: PendingPush}>}> */
    private array $frames = [];

    /** @var (Closure(Throwable): void)|null */
    private ?Closure $reporter;

    /**
     * @param  (Closure(Throwable): void)|null  $reporter  where a flush failure
     *                                                     that cannot be thrown goes
     */
    public function __construct(?Closure $reporter = null)
    {
        $this->reporter = $reporter;
    }

    /**
     * Run `$body` as a scope and flush its pushes when it returns. `$all`:
     * collect the pushes of every connection (bulk()), not only of opt-in
     * connections — and discard them if `$body` throws (see the class doc).
     */
    public function scope(callable $body, bool $all = false): mixed
    {
        $this->frames[] = ['all' => $all, 'entries' => []];
        $depth = count($this->frames);

        try {
            $result = $body();
        } catch (Throwable $e) {
            $collected = $this->popTo($depth);

            if (! $all) {
                $this->flushQuietly($collected);
            }

            throw $e;
        }

        $this->flush($this->popTo($depth));

        return $result;
    }

    /**
     * Would a push from a connection with `$optedIn` batching be collected
     * right now?
     */
    public function collects(bool $optedIn): bool
    {
        $top = end($this->frames);

        return $top !== false && ($optedIn || $top['all']);
    }

    /** Collect one push; its id and JobQueued event arrive with the flush. */
    public function add(Client $client, array $params): PendingPush
    {
        $pending = new PendingPush();
        $this->frames[array_key_last($this->frames)]['entries'][] = [
            'client' => $client,
            'params' => $params,
            'pending' => $pending,
        ];

        return $pending;
    }

    /** Number of collected, unsent pushes (all scopes). */
    public function pending(): int
    {
        return array_sum(array_map(fn ($f) => count($f['entries']), $this->frames));
    }

    /**
     * Safety net between requests/jobs: a scope always pops its frame, so this
     * finds nothing unless one never ended. Whatever it finds is sent, not
     * dropped (a failure is reported), and the stack is emptied.
     */
    public function reset(): void
    {
        $frames = $this->frames;
        $this->frames = [];

        $this->flushQuietly(array_merge(...array_map(fn ($f) => $f['entries'], $frames)));
    }

    /**
     * Send `$entries`, one call per client and per MAX_BATCH jobs, then hand
     * each its id and fire the JobQueued events in push order. Throws
     * QueuePushException when a call fails; the jobs of later calls are not
     * sent. Every job that IS stored gets its JobQueued first: those of
     * earlier calls and, against an old runtime that is pushed job by job,
     * those of the failing chunk before the failing job
     * (PartialPushException). A JobQueued listener that throws does not stop
     * the other events; the first such exception is rethrown at the end.
     *
     * @param  list<array{client: Client, params: array<string, mixed>, pending: PendingPush}>  $entries
     */
    private function flush(array $entries): void
    {
        if ($entries === []) {
            return;
        }

        $groups = [];
        foreach ($entries as $entry) {
            $groups[spl_object_id($entry['client'])][] = $entry;
        }

        $sent = [];
        foreach ($groups as $group) {
            foreach (array_chunk($group, self::MAX_BATCH) as $chunk) {
                try {
                    $ids = $chunk[0]['client']->pushBatch(array_map(fn ($e) => $e['params'], $chunk));
                } catch (Throwable $e) {
                    // Job-by-job fallback (old runtime): the jobs of this
                    // chunk before the failing one ARE stored.
                    if ($e instanceof PartialPushException) {
                        foreach ($e->storedIds() as $i => $id) {
                            $chunk[$i]['pending']->resolve($id);
                            $sent[] = $chunk[$i];
                        }
                    }

                    // Stored jobs (earlier calls, and the partial ones above)
                    // still get their JobQueued events before the failure is
                    // thrown (which wins over a listener's exception; that
                    // one is reported).
                    try {
                        $this->announce($sent);
                    } catch (Throwable $listenerError) {
                        $this->report($listenerError);
                    }

                    throw QueuePushException::batchFailed(count($sent), count($entries), $e);
                }

                foreach ($chunk as $i => $entry) {
                    $entry['pending']->resolve($ids[$i]);
                    $sent[] = $entry;
                }
            }
        }

        // Push order, not call order (they differ only with several clients).
        $this->announce($entries);
    }

    /**
     * Fire the JobQueued events of sent entries. A listener that throws does
     * not stop the others; the first such exception is rethrown at the end.
     */
    private function announce(array $entries): void
    {
        $first = null;
        foreach ($entries as $entry) {
            try {
                $entry['pending']->announce();
            } catch (Throwable $e) {
                $first ??= $e;
            }
        }

        if ($first !== null) {
            throw $first;
        }
    }

    private function flushQuietly(array $entries): void
    {
        try {
            $this->flush($entries);
        } catch (Throwable $e) {
            $this->report($e);
        }
    }

    /**
     * Pop frames down to (and including) the one at `$depth` and return its
     * entries. Normally that is just the top frame; a deeper frame left open
     * (an inner scope that never ended) is merged in rather than lost.
     */
    private function popTo(int $depth): array
    {
        $entries = [];
        while (count($this->frames) >= $depth) {
            $frame = array_pop($this->frames);
            $entries = array_merge($frame['entries'], $entries);
        }

        return $entries;
    }

    private function report(Throwable $e): void
    {
        try {
            if ($this->reporter !== null) {
                ($this->reporter)($e);

                return;
            }
        } catch (Throwable) {
            // fall through to stderr
        }

        fwrite(STDERR, sprintf("Phord queue: %s: %s\n", $e::class, $e->getMessage()));
    }
}
