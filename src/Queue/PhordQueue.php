<?php

namespace Phord\Laravel\Queue;

use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Queue;
use Phord\Queue\Client;

/**
 * The `phord` queue connection. push()/pushRaw() build Laravel's standard job
 * payload and send it to the BEAM via the back-channel (queue.push) — the job
 * goes into Phord's store, NOT Laravel's `jobs` table.
 *
 * pop() returns null: Elixir owns the execution loop (it pushes jobs to the
 * dedicated queue-worker), so Laravel's `queue:work` is never run.
 *
 * Batched pushes (issue #74, docs/design-records/queue-postgres.md §4b): with
 * `batch_pushes` on, push()/later() during an HTTP request are collected and
 * sent in one `queue.push_batch` call when the request's response is built
 * (pushes while a queue job runs stay immediate). bulk() always sends its jobs in one call. A collected push
 * returns null and its JobQueued event fires at the flush, with the real id.
 */
class PhordQueue extends Queue implements QueueContract
{
    // Caps on a projected filter-map (docs/design-records/job-filters.md §8.2): safety guards
    // that keep phordFilters() a small index of domain identifiers, not an
    // accidental payload-sized projection that would bloat the GIN index. Fixed
    // constants, not a user knob.
    private const FILTERS_MAX_KEYS = 32;
    private const FILTERS_MAX_VALUE_BYTES = 256;

    /**
     * `$dispatchAfterCommit` is the connection's `after_commit` setting, stored
     * on the base Queue property that enqueueUsing() consults — exactly as
     * Laravel's DatabaseQueue/RedisQueue take it (issue #38).
     */
    public function __construct(
        private Client $client,
        private string $default = 'default',
        $dispatchAfterCommit = false,
        private ?PushBuffer $buffer = null,
        private bool $batchPushes = false,
    ) {
        $this->dispatchAfterCommit = $dispatchAfterCommit;
    }

    public function size($queue = null)
    {
        // Real ready-job count from the BEAM store (queue.depth back-channel).
        return $this->client->size($this->getQueue($queue));
    }

    public function pendingSize($queue = null)
    {
        return 0;
    }

    public function delayedSize($queue = null)
    {
        return 0;
    }

    public function reservedSize($queue = null)
    {
        return 0;
    }

    public function creationTimeOfOldestPendingJob($queue = null)
    {
        return null;
    }

    public function push($job, $data = '', $queue = null)
    {
        // Through enqueueUsing(), like Laravel's own queues: it defers the push
        // until the open DB transaction commits (and drops it on rollback) when
        // the connection's after_commit or the job's afterCommit asks for it,
        // and raises JobQueueing/JobQueued. Filters are read off the job OBJECT
        // here (they're not in the payload) and threaded through pushRaw's
        // options to the BEAM alongside it.
        return $this->idOrNull($this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data),
            $queue,
            null,
            fn ($payload, $queue) => $this->send(
                $payload,
                $queue,
                ['phord_filters' => $this->phordFiltersFor($job)]
            )
        ));
    }

    /**
     * Push a built payload at once (never collected: a direct pushRaw() caller
     * gets the id back, as before).
     */
    public function pushRaw($payload, $queue = null, array $options = [])
    {
        return $this->client->push(...$this->pushArguments($payload, $queue, $options));
    }

    /**
     * The push behind push()/later(), after enqueueUsing() raised JobQueueing
     * (and waited for the commit, for an after_commit job): collected into the
     * PushBuffer when a scope collects this connection's pushes, else pushed at
     * once. A collected push returns its PendingPush, which
     * raiseJobQueuedEvent() recognises.
     */
    protected function send($payload, $queue, array $options): mixed
    {
        if ($this->buffer?->collects($this->batchPushes)) {
            return $this->buffer->add(
                $this->client,
                Client::pushParams(...$this->pushArguments($payload, $queue, $options))
            );
        }

        return $this->pushRaw($payload, $queue, $options);
    }

    /**
     * Laravel raises JobQueued right after the push callback, with what it
     * returned as the job id. For a collected push that is a PendingPush, and
     * the id does not exist yet: the event is held and fired by the flush, with
     * the real id, once the job is stored. A push that never gets stored (the
     * flush failed) gets no JobQueued — as when a direct push throws.
     */
    protected function raiseJobQueuedEvent(...$args)
    {
        // ($queue, $jobId, $job, $payload, $delay) since Laravel 11.x; older
        // 11.0 releases pass no $queue. Variadic keeps the override compatible
        // with both, and the id is found by position.
        $idAt = count($args) >= 5 ? 1 : 0;
        $jobId = $args[$idAt] ?? null;

        if ($jobId instanceof PendingPush) {
            $jobId->onPushed(function (string $id) use ($args, $idAt) {
                $args[$idAt] = $id;
                parent::raiseJobQueuedEvent(...$args);
            });

            return;
        }

        parent::raiseJobQueuedEvent(...$args);
    }

    /**
     * Client::push() arguments for a built payload.
     *
     * @return array{0: string, 1: string, 2: int, 3: int|null, 4: array, 5: array|null, 6: string|null}
     */
    private function pushArguments($payload, $queue, array $options): array
    {
        $retry = $this->retryConfigFromPayload($payload);

        return [
            $payload,
            $this->getQueue($queue),
            (int) ($options['delay'] ?? 0),
            $retry['max_attempts'],
            $retry,
            $options['phord_filters'] ?? null,
            $this->jobClassFromPayload($payload),
        ];
    }

    /** A collected push has no id yet: its caller gets null. */
    private function idOrNull(mixed $result): mixed
    {
        return $result instanceof PendingPush ? null : $result;
    }

    public function later($delay, $job, $data = '', $queue = null)
    {
        // Real delay now: seconds until the job becomes runnable (available_at),
        // measured when the push happens. Deferred past commit like push().
        // $delay goes to createPayload() as in Laravel's DatabaseQueue/RedisQueue,
        // which stamps payload['delay'] (seconds): Job::backoff()'s fallback
        // when the job has no $backoff (see retryConfigFromPayload).
        return $this->idOrNull($this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data, $delay),
            $queue,
            $delay,
            fn ($payload, $queue, $delay) => $this->send(
                $payload,
                $queue,
                [
                    'delay' => $this->secondsUntil($delay),
                    'phord_filters' => $this->phordFiltersFor($job),
                ]
            )
        ));
    }

    /**
     * Push several jobs (Bus::batch, Batch::add, Queue::bulk). The inherited
     * Queue::bulk() calls push() for every job and so drops each job's delay;
     * like Laravel's RedisQueue::bulk(), a job with a delay goes through later()
     * instead (issue #70). Both paths go through enqueueUsing(), so after_commit
     * and the JobQueueing/JobQueued events apply per job, as for a single dispatch.
     *
     * The jobs are sent in ONE `queue.push_batch` call when the loop ends
     * (issue #74), whether or not the connection batches pushes: bulk()
     * returns nothing, so no caller waits for an id, and a failure is still
     * thrown from bulk(). Up to PushBuffer::MAX_BATCH (500) jobs that is all
     * or nothing — a failed call, or an exception while building a job's
     * payload, stores none (before, the jobs up to the failing one were) —
     * except after_commit jobs inside a transaction: those registered before
     * a throw are still pushed at commit if the caller catches and commits;
     * a bigger bulk is atomic per chunk of 500 only. Against a runtime that
     * predates queue.push_batch it falls back to one push per job. JobQueueing fires per job
     * during the loop, JobQueued for every job after the call. Even inside a
     * scope that collects this connection's pushes the bulk is sent when
     * bulk() returns, not with the enclosing scope: Batch::add() calls bulk()
     * inside a DB transaction that also bumps the batch's total_jobs, and a
     * push failure must roll that back. after_commit jobs inside a transaction
     * are pushed at commit, as before.
     */
    public function bulk($jobs, $data = '', $queue = null)
    {
        $loop = function () use ($jobs, $data, $queue) {
            foreach ((array) $jobs as $job) {
                $delay = $this->bulkJobDelay($job);

                if (isset($delay)) {
                    $this->later($delay, $job, $data, $queue);
                } else {
                    $this->push($job, $data, $queue);
                }
            }
        };

        if ($this->buffer === null) {
            $loop();

            return;
        }

        $this->buffer->scope($loop, all: true);
    }

    /** Does this connection collect pushes in a PushBuffer scope? */
    public function batchesPushes(): bool
    {
        return $this->batchPushes;
    }

    /**
     * A bulk-pushed job's delay: its `$delay`, else its #[Delay] attribute,
     * read as newer Laravel's own bulk() and Bus\Dispatcher do. Laravel versions
     * without queue attributes (the base Queue has no getAttributeValue(), or
     * there is no Delay attribute) only have the `$delay` property.
     */
    protected function bulkJobDelay($job): mixed
    {
        if (! is_object($job)) {
            return null;
        }

        if (method_exists($this, 'getAttributeValue') && class_exists(\Illuminate\Queue\Attributes\Delay::class)) {
            return $this->getAttributeValue($job, \Illuminate\Queue\Attributes\Delay::class, 'delay');
        }

        return $job->delay ?? null;
    }

    public function pop($queue = null)
    {
        return null;
    }

    protected function getQueue($queue)
    {
        return $queue ?: $this->default;
    }

    /**
     * The job's class name, read PHP-side from the Laravel payload envelope it
     * owns (`displayName`, falling back to `data.commandName` — mirrors the
     * Elixir class_of/1 precedence). Threaded to the BEAM as an indexed scalar
     * so findability can GROUP BY / facet on job class WITHOUT the BEAM parsing
     * the opaque payload (docs/design-records/job-findability-query.md §0) — exactly how
     * retryConfigFromPayload reads $tries etc. from the same envelope. null when
     * the envelope isn't the expected shape (e.g. a non-Laravel raw push).
     */
    protected function jobClassFromPayload($payload): ?string
    {
        if (! is_string($payload)) {
            return null;
        }

        $p = json_decode($payload, true);
        if (! is_array($p)) {
            return null;
        }

        $name = $p['displayName'] ?? ($p['data']['commandName'] ?? null);

        return is_string($name) && $name !== '' ? $name : null;
    }

    /**
     * Project a job's opt-in scalar filter-map for indexed findability
     * (docs/design-records/job-filters.md). PHP owns the payload, so PHP — not the BEAM — decides
     * what in it is filterable and hands the BEAM a flat scalar map alongside the
     * opaque payload (never inside it).
     *
     * Rules: opt-in via phordFilters() (absent ⇒ null, no regression); flat,
     * scalar-only (arrays/objects/null skipped — an index of identifiers, not a
     * payload copy); values STRINGIFIED so the stored jsonb is uniformly
     * {string:string} and value-equality agrees whether queried as `@>`
     * (GIN-indexed) or `->>`; capped (keys/value-bytes) to protect the index.
     * Derived from the job OBJECT, so a raw pushRaw() with no job contributes none.
     *
     * @return array<string,string>|null
     */
    protected function phordFiltersFor($job): ?array
    {
        if (! is_object($job) || ! method_exists($job, 'phordFilters')) {
            return null;
        }

        $raw = $job->phordFilters();
        if (! is_array($raw)) {
            return null;
        }

        $filters = [];

        foreach ($raw as $key => $value) {
            if (count($filters) >= self::FILTERS_MAX_KEYS) {
                break;
            }

            if (! is_scalar($value)) {
                continue; // skip arrays/objects/null — not a payload copy
            }

            $string = is_bool($value) ? ($value ? 'true' : 'false') : (string) $value;
            // mb_strcut caps by BYTES without splitting a multibyte char (keeps
            // the value valid UTF-8 for json_encode).
            $filters[(string) $key] = mb_strcut($string, 0, self::FILTERS_MAX_VALUE_BYTES);
        }

        return $filters === [] ? null : $filters;
    }

    /**
     * Extract the retry config Laravel already serialized into the payload
     * (maxTries/backoff/maxExceptions/retryUntil — see Queue::createObjectPayload)
     * and hand it to Elixir as explicit numbers. The payload stays opaque to the
     * BEAM; we only read our own just-built envelope here.
     *
     * `max_attempts`: null when the job set no tries (Phord applies its default);
     * 0 is preserved and means UNLIMITED, exactly as Laravel (`maxTries === 0`).
     *
     * `backoff`: the job's `$backoff`, else a non-zero dispatch delay later()
     * stamped as `payload['delay']`, else null (Phord applies its default). This
     * is Laravel's `Job::backoff()`: `payload['backoff'] ?? payload['delay']`;
     * a zero delay acts as none, since Laravel's default backoff is also 0.
     *
     * @return array{max_attempts: int|null, backoff: string|null, max_exceptions: int|null, retry_until: int|null}
     */
    protected function retryConfigFromPayload($payload): array
    {
        $p = is_string($payload) ? (json_decode($payload, true) ?: []) : [];
        // A zero delay counts as no delay here (Laravel's default backoff is 0
        // too), so Phord's exponential default still guards against retry storms.
        $backoff = $p['backoff'] ?? (($p['delay'] ?? null) ?: null);

        return [
            'max_attempts' => isset($p['maxTries']) && $p['maxTries'] !== null ? (int) $p['maxTries'] : null,
            'backoff' => $backoff !== null ? (string) $backoff : null,
            'max_exceptions' => isset($p['maxExceptions']) && $p['maxExceptions'] !== null ? (int) $p['maxExceptions'] : null,
            'retry_until' => isset($p['retryUntil']) && $p['retryUntil'] !== null ? (int) $p['retryUntil'] : null,
        ];
    }
}
