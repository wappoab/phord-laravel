<?php

namespace Phord\Laravel\Queue;

use Illuminate\Queue\Connectors\ConnectorInterface;
use Phord\Channel;
use Phord\Queue\Client;

/**
 * Connector for the `phord` queue driver. Builds a PhordQueue that pushes jobs
 * to the BEAM over the back-channel. The QueueManager sets the connection name
 * and container on the returned queue. `after_commit` is honoured as in
 * Laravel's own connectors: jobs pushed inside a DB transaction wait for commit.
 */
class PhordConnector implements ConnectorInterface
{
    public function __construct(private Channel $channel) {}

    public function connect(array $config)
    {
        return new PhordQueue(
            new Client($this->channel),
            $config['queue'] ?? 'default',
            $config['after_commit'] ?? null
        );
    }
}
