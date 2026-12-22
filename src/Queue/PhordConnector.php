<?php

namespace Phord\Laravel\Queue;

use Illuminate\Queue\Connectors\ConnectorInterface;
use Phord\Channel;
use Phord\Env;
use Phord\Queue\Client;
use WeakMap;

/**
 * Connector for the `phord` queue driver. Builds a PhordQueue that pushes jobs
 * to the BEAM over the back-channel. The QueueManager sets the connection name
 * and container on the returned queue. `after_commit` is honoured as in
 * Laravel's own connectors: jobs pushed inside a DB transaction wait for commit.
 *
 * `batch_pushes` (default: env PHORD_QUEUE_BATCH_PUSHES, else off) collects the
 * connection's pushes per HTTP request and sends them in one call
 * (issue #74; docs/design-records/queue-postgres.md §4b).
 */
class PhordConnector implements ConnectorInterface
{
    /**
     * One Client per Channel, shared by every connection over it, so a flush
     * sends the pushes of all those connections in one call (PushBuffer groups
     * by client).
     *
     * @var WeakMap<Channel, Client>|null
     */
    private static ?WeakMap $clients = null;

    public function __construct(private Channel $channel, private ?PushBuffer $buffer = null) {}

    public function connect(array $config)
    {
        self::$clients ??= new WeakMap();

        return new PhordQueue(
            self::$clients[$this->channel] ??= new Client($this->channel),
            $config['queue'] ?? 'default',
            $config['after_commit'] ?? null,
            $this->buffer,
            self::flag($config['batch_pushes'] ?? Env::read('PHORD_QUEUE_BATCH_PUSHES'))
        );
    }

    /** true/1/on/yes (bool or string) → true; anything else, null included → false. */
    private static function flag(mixed $value): bool
    {
        return filter_var($value, FILTER_VALIDATE_BOOLEAN);
    }
}
