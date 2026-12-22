<?php

namespace Phord\Laravel\Queue;

use RuntimeException;
use Throwable;

/**
 * A batched push (PushBuffer flush, issue #74) failed. The message counts the
 * jobs that were not stored and, when some were, how many. A queue.push_batch
 * call stores all of its jobs or none; against a runtime without it the jobs
 * go one by one and the ones before the failing job are stored (counted).
 * The code is the back-channel error's (e.g. -32001 "database busy"), the
 * previous exception the failure.
 */
class QueuePushException extends RuntimeException
{
    public static function batchFailed(int $sent, int $total, Throwable $previous): self
    {
        $unsent = $total - $sent;

        return new self(
            sprintf(
                'Phord queue: %d buffered job(s) were not pushed%s: %s',
                $unsent,
                $sent > 0 ? sprintf(' (%d of %d were)', $sent, $total) : '',
                $previous->getMessage()
            ),
            (int) $previous->getCode(),
            $previous
        );
    }
}
