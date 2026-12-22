<?php

namespace Phord\Laravel\Queue;

use Closure;

/**
 * A push PushBuffer collected but has not sent yet (issue #74). Its job id is
 * only known once the batch is stored, so PhordQueue holds the JobQueued event
 * here (onPushed) and the flush fires it with the real id (announce). A push
 * that ends up collected returns null to its caller (like Laravel's own
 * after_commit path), never this object.
 */
final class PendingPush
{
    private ?string $id = null;

    /** @var list<Closure(string): void> */
    private array $callbacks = [];

    private bool $announced = false;

    /** The BEAM's job id, once the flush stored the job; null before. */
    public function id(): ?string
    {
        return $this->id;
    }

    /** Run `$callback` with the job id once the job is stored. */
    public function onPushed(Closure $callback): void
    {
        $this->callbacks[] = $callback;
    }

    /** @internal PushBuffer: the job is stored under `$id`. */
    public function resolve(string $id): void
    {
        $this->id = $id;
    }

    /** @internal PushBuffer: run the callbacks (once). */
    public function announce(): void
    {
        if ($this->announced || $this->id === null) {
            return;
        }

        $this->announced = true;

        foreach ($this->callbacks as $callback) {
            $callback($this->id);
        }
    }
}
