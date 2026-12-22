<?php

namespace Phord\Laravel\Http;

use Closure;
use Illuminate\Http\Request;
use Phord\Laravel\PhordManager;

/**
 * Makes an HTTP request a PushBuffer scope (issue #74): the queue pushes of a
 * `phord` connection with `batch_pushes` on are collected while the request is
 * handled and sent in one `queue.push_batch` call before the response leaves
 * this middleware — so a failed flush still turns into an error response
 * (Laravel's pipeline renders the exception), exactly where a failed direct
 * push would have. Connections without `batch_pushes` are not affected.
 *
 * The provider prepends it to the global stack, so it is the outermost
 * middleware and collects what every other middleware dispatches too. Pushes
 * after the response is built (terminable middleware, afterResponse()
 * dispatches, terminating callbacks) run outside the scope and go at once.
 */
class BufferQueuePushes
{
    public function handle(Request $request, Closure $next): mixed
    {
        return app('phord')->pushBuffer()->scope(fn () => $next($request));
    }
}
