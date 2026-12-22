<?php

namespace Phord\Laravel\Octane;

use Illuminate\Foundation\Application;
use Illuminate\Http\Request;
use Laravel\Octane\Contracts\Client;
use Laravel\Octane\Octane;
use Laravel\Octane\OctaneResponse;
use Laravel\Octane\RequestContext;
use Phord\Laravel\Http\PhordFileResponse;
use Phord\Worker\Connection;
use Phord\Worker\ServerParams;
use Symfony\Component\HttpFoundation\BinaryFileResponse;
use Symfony\Component\HttpFoundation\FileBag;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpFoundation\StreamedResponse;
use Throwable;

/**
 * Octane client/driver for Phord's worker transport.
 *
 * Octane is server-agnostic: a Client marshals the transport's request into an
 * Illuminate request and writes the response back over the transport. The actual
 * wire (two length-prefixed frames per message) lives in the framework-agnostic
 * Phord\Worker\Connection; this class is the Laravel-specific adaptation —
 * building the Illuminate request and extracting the Symfony response.
 *
 * Unlike the RoadRunner driver we do NOT go through PSR-7 (no nyholm/psr7
 * dependency): we build the Illuminate request straight from the JSON header +
 * raw body frame, and read the Symfony response straight back.
 */
class PhordClient implements Client
{
    public function __construct(private Connection $connection) {}

    /**
     * Marshal the request (JSON header in $context->data, raw body injected as
     * $context->data['body']) into an Illuminate request.
     */
    public function marshalRequest(RequestContext $context): array
    {
        $data = $context->data;

        $method = $data['method'] ?? 'GET';
        $uri = $data['uri'] ?? '/';
        $headers = $data['headers'] ?? [];
        $body = $data['body'] ?? '';

        // Headers as $_SERVER HTTP_* vars (host detection, content negotiation,
        // etc.), plus the connection facts Elixir sends alongside them —
        // REMOTE_ADDR/REMOTE_PORT (the real TCP peer, so $request->ip() and
        // TrustProxies work), SERVER_PORT and HTTPS. The uri is a bare request
        // target, so Request::create keeps these instead of its defaults.
        $server = ServerParams::fromHeader($data);
        $contentType = $server['CONTENT_TYPE'] ?? '';

        // Symfony's Request::create does NOT parse a body passed as raw content
        // into the request bag. Parse the two body formats ourselves:
        //   * x-www-form-urlencoded -> $parameters (request bag for form posts)
        //   * multipart/form-data   -> fields + uploaded files
        // JSON is read by Laravel straight from the raw content, so leave as-is.
        $parameters = [];
        $files = [];
        $multipartFields = [];

        if ($body !== '' && stripos($contentType, 'application/x-www-form-urlencoded') !== false) {
            parse_str($body, $parameters);
        } elseif ($body !== '' && stripos($contentType, 'multipart/form-data') !== false) {
            if ($boundary = MultipartParser::boundary($contentType)) {
                [$multipartFields, $files] = MultipartParser::parse($body, $boundary);
            }
        }

        // Cookies must be passed as the $cookies bag — Symfony does NOT derive
        // them from HTTP_COOKIE. Without this, every request gets a fresh session
        // (sessions/auth break entirely).
        $cookies = $this->parseCookies($headers['cookie'] ?? '');

        $request = Request::create($uri, $method, $parameters, $cookies, [], $server, $body);

        if ($files !== []) {
            $this->installFiles($request->files, $files);
        }

        // For multipart, Symfony routes $parameters to the query bag, so push the
        // parsed fields explicitly into the request (POST) bag.
        if (! empty($multipartFields)) {
            $request->request->add($multipartFields);
        }

        return [$request, $context];
    }

    /**
     * Put the parsed uploads into the request's FileBag as they are.
     *
     * MultipartParser already returns what php-fpm's Request::capture() ends up
     * with (FileBag's conversion of $_FILES plus Laravel's filterFiles()): a
     * tree of UploadedFile objects. Passing it through FileBag's constructor or
     * add() would run convertFileInformation() again, which takes any array
     * whose keys are exactly PHP's $_FILES keys (error, name, size, tmp_name,
     * type[, full_path]) for raw $_FILES data. User-chosen field names
     * (x[name], x[type], x[tmp_name], x[error], x[size]) produce such an array,
     * and converting it throws a TypeError. So the tree is written straight
     * into the bag's parameters; replacing $request->files instead is
     * deprecated since Symfony 8.1.
     */
    private function installFiles(FileBag $bag, array $files): void
    {
        (function (array $files): void {
            $this->parameters = $files;
        })->call($bag, $files);
    }

    /**
     * Parse a "Cookie:" header value ("a=b; c=d") into a name => value map,
     * URL-decoding values to mirror PHP's $_COOKIE.
     */
    private function parseCookies(string|array $header): array
    {
        $header = is_array($header) ? implode('; ', $header) : $header;
        $cookies = [];

        foreach (explode(';', $header) as $pair) {
            $pair = trim($pair);
            if ($pair === '') {
                continue;
            }

            [$name, $value] = array_pad(explode('=', $pair, 2), 2, '');
            $cookies[trim($name)] = urldecode($value);
        }

        return $cookies;
    }

    /**
     * Send the response back to Elixir as a header frame + a raw body frame.
     */
    public function respond(RequestContext $context, OctaneResponse $octaneResponse): void
    {
        $response = $octaneResponse->response;

        // A PhordFileResponse under one of the front's roots: hand the file to
        // the front (x-phord-sendfile) instead of reading it into a frame.
        if (($path = PhordFileResponse::offloadPath($response)) !== null) {
            $this->connection->writeResponse(...self::offloaded($response, $path));

            return;
        }

        // Only an offloaded PhordFileResponse may carry x-phord-sendfile. A copy
        // the app set itself (a route that proxies an upstream and copies its
        // headers, say) would let whoever wrote it make the front send any file
        // under the roots: drop it, every copy, whatever its case.
        $response->headers->remove(PhordFileResponse::HEADER);

        if ($response instanceof StreamedResponse || $response instanceof BinaryFileResponse) {
            // For file downloads and streamed responses, getContent() is empty —
            // the body is produced by sendContent(). Buffer it into one frame.
            // This supports FINITE downloads/streams; open-ended streaming (SSE,
            // response()->eventStream) is NOT supported by the one-request /
            // one-response framing model and would block here. (Documented limit.)
            $content = self::bufferContent($response);
        } else {
            $content = $response->getContent();

            // Prepend any buffered output the app echoed during the request.
            if (! empty($octaneResponse->outputBuffer)) {
                $content = $octaneResponse->outputBuffer . $content;
            }
        }

        $this->connection->writeResponse($response->getStatusCode(), $response->headers->all(), $content);
    }

    /**
     * Run the response's sendContent() into an output buffer and return what
     * it wrote, leaving the buffer level as it found it.
     *
     * The callback is app code and may close our buffer (ob_end_clean) or open
     * its own and not close it, before returning or throwing. So unwind to the
     * level recorded before ob_start() rather than assume the top buffer is
     * ours: closing a buffer that is not there raises a notice, which Laravel
     * turns into an ErrorException that would replace the real exception, and
     * a buffer left open would swallow the worker's later output.
     */
    private static function bufferContent(Response $response): string
    {
        $level = ob_get_level();
        ob_start();

        try {
            $response->sendContent();
        } catch (Throwable $e) {
            while (ob_get_level() > $level) {
                ob_end_clean();
            }

            throw $e;
        }

        // Buffers the callback left open hold output it wrote: fold them into
        // ours. If it closed ours, what it wrote went past us; nothing is left.
        while (ob_get_level() > $level + 1) {
            ob_end_flush();
        }

        return ob_get_level() > $level ? (string) ob_get_clean() : '';
    }

    /**
     * The status and headers that hand $path to the front, with an empty body.
     * The front answers Range requests itself, so a range Symfony already
     * prepared (206 / 416, Content-Range) is undone and the front sees the
     * request's Range header instead; Content-Length is the front's to set.
     *
     * @return array{0: int, 1: array<string, list<string|null>>, 2: string}
     */
    public static function offloaded(Response $response, string $path): array
    {
        $status = $response->getStatusCode();
        if ($status === 206 || $status === 416) {
            $status = 200;
        }

        $headers = $response->headers->all();
        unset($headers['content-length'], $headers['content-range'], $headers['transfer-encoding'], $headers['accept-ranges']);
        $headers[PhordFileResponse::HEADER] = [$path];

        return [$status, $headers, ''];
    }

    /**
     * Answer a request whose exception escaped the app with a 500.
     *
     * Octane's Worker::handle calls this for a throwable that Laravel's
     * exception handler never saw (or that it threw itself) while no response
     * has been sent yet: an exception from a RequestReceived listener, from the
     * exception handler's own rendering, or from respond() — a streamed or file
     * response whose callback throws while its body is produced. Exceptions
     * after the response is written (terminate(), RequestTerminated) don't get
     * here: the client already has its answer.
     *
     * The body is what Octane's own clients send: the full exception in debug
     * mode and a bare message otherwise, so a production 500 does not leak SQL,
     * paths or request values. The exception also goes to STDERR, which Phord
     * logs as "[php worker] ...", so the cause is not lost whatever the app's
     * log channel; Octane reports it through the app's exception handler too
     * (WorkerErrorOccurred → ReportException).
     */
    public function error(Throwable $e, Application $app, Request $request, RequestContext $context): void
    {
        Octane::writeError(sprintf(
            'Phord worker: unhandled %s answered with 500 (%s %s): %s in %s:%d',
            $e::class,
            $request->getMethod(),
            $request->getPathInfo(),
            $e->getMessage(),
            $e->getFile(),
            $e->getLine(),
        ));

        // Fail closed: if the config itself is what broke, show nothing.
        try {
            $debug = (bool) $app->make('config')->get('app.debug');
        } catch (Throwable) {
            $debug = false;
        }

        $this->connection->writeResponse(
            500,
            ['content-type' => ['text/plain; charset=UTF-8']],
            Octane::formatExceptionForClient($e, $debug),
        );
    }
}
