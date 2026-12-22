<?php

namespace Phord\Laravel\Queue;

use RuntimeException;

/**
 * Stand-in for a job's exception when the PHP process handling a `fail`
 * instruction is not the one that ran the job, so the original Throwable is
 * gone. Carries the message and the original class name Elixir recorded
 * (docs/design-records/queue-retry-semantics.md §12).
 */
class RemoteJobException extends RuntimeException
{
    public ?string $originalClass = null;

    public static function from(?string $message, ?string $originalClass): self
    {
        $e = new self($message ?? 'Job failed');
        $e->originalClass = $originalClass;

        return $e;
    }
}
