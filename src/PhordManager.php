<?php

namespace Phord\Laravel;

use Phord\Cache;
use Phord\Channel;
use Phord\Laravel\Queue\PushBuffer;
use Phord\Process\BeamSupervisor;
use Throwable;

/**
 * Process-level accessor behind the `Phord` facade. Caches the Channel (and the
 * Cache client over it) as statics for the process lifetime — which is exactly
 * the desired lifecycle: persistent across requests within an Octane worker,
 * per-request under FPM (where the process *is* the request).
 *
 * Coordinates come from Phord\Env (Elixir-injected), so `new Channel()` needs no
 * arguments.
 */
class PhordManager
{
    private static ?Channel $channel = null;

    private static ?Cache $cache = null;

    private static ?BeamSupervisor $processes = null;

    private static ?PushBuffer $pushBuffer = null;

    public function channel(): Channel
    {
        return self::$channel ??= new Channel();
    }

    public function cache(): Cache
    {
        return self::$cache ??= new Cache($this->channel());
    }

    /** Client for BEAM-supervised long-running PhordProcess instances. */
    public function processes(): BeamSupervisor
    {
        return self::$processes ??= new BeamSupervisor($this->channel());
    }

    /**
     * The process-wide queue push buffer (issue #74). One per process, like the
     * channel, so the queues the QueueManager keeps across Octane requests and
     * the per-request middleware share it. A flush failure that cannot be
     * thrown is reported through the app's exception handler.
     */
    public function pushBuffer(): PushBuffer
    {
        return self::$pushBuffer ??= new PushBuffer(static function (Throwable $e): void {
            report($e);
        });
    }

    /** Tear down the channel (tests / explicit shutdown). */
    public function reset(): void
    {
        // The buffer itself is kept: queue connections the QueueManager has
        // cached hold this instance, so replacing it would split them from
        // the middleware. Emptying it is all a reset needs.
        self::$pushBuffer?->reset();
        if (self::$channel) {
            self::$channel->close();
        }
        self::$channel = null;
        self::$cache = null;
        self::$processes = null;
    }
}
