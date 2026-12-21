<?php

namespace Phord\Laravel\Http;

use Illuminate\Support\Str;
use Symfony\Component\HttpFoundation\BinaryFileResponse;
use Symfony\Component\HttpFoundation\HeaderUtils;
use Symfony\Component\HttpFoundation\Response;

/**
 * A file response that Phord's front sends itself (issue #46).
 *
 * Under Phord's worker backend, PhordClient answers it with the response
 * header `x-phord-sendfile: <real path>` and an empty body, and the front sends
 * the file with sendfile: the body never passes through PHP or the worker frame,
 * so a large download costs no worker memory and is not capped by
 * memory_limit. Range requests are answered by the front.
 *
 * Everywhere else it is a plain BinaryFileResponse that PHP sends itself: under
 * the fpm backend, `php artisan serve`, tests, or when the file is not under
 * one of the front's roots (PHORD_SENDFILE_ROOTS, which the front passes to the
 * worker), or when it is deleted after sending (the front reads it later).
 *
 * The app keeps authorisation, signed URLs, throttling and logging; only the
 * bytes are handed over. Use it like response()->file() / download():
 *
 *     return PhordFileResponse::file($path);
 *     return PhordFileResponse::download($path, 'export.csv');
 *     return response()->phordFile($path);            // the same, as macros
 *     return response()->phordDownload($path, 'export.csv');
 */
class PhordFileResponse extends BinaryFileResponse
{
    /** The response header the front acts on. */
    public const HEADER = 'x-phord-sendfile';

    /** Shown inline, like response()->file(). */
    public static function file(\SplFileInfo|string $file, array $headers = []): static
    {
        return new static($file, 200, $headers);
    }

    /** As an attachment, like response()->download(). */
    public static function download(\SplFileInfo|string $file, ?string $name = null, array $headers = [], string $disposition = HeaderUtils::DISPOSITION_ATTACHMENT): static
    {
        $response = new static($file, 200, $headers, true, $disposition);

        if ($name !== null) {
            $response->setContentDisposition($disposition, $name, str_replace('%', '', Str::ascii($name)));
        }

        return $response;
    }

    /**
     * The real path the front may send for $response, or null when PHP must
     * send it itself. `$roots` is PHORD_SENDFILE_ROOTS (colon-separated
     * absolute paths, empty = off), which the front sets for its worker.
     */
    public static function offloadPath(Response $response, ?string $roots = null): ?string
    {
        if (! $response instanceof self || $response->shouldDeleteFileAfterSend()) {
            return null;
        }

        if ($response->isInformational() || in_array($response->getStatusCode(), [204, 304], true)) {
            return null;
        }

        $roots ??= (string) getenv('PHORD_SENDFILE_ROOTS');
        $real = realpath($response->getFile()->getPathname());

        if ($real === false || ! is_file($real)) {
            return null;
        }

        foreach (explode(':', $roots) as $root) {
            $root = $root === '' ? false : realpath($root);
            if ($root === false) {
                continue;
            }

            if ($root === '/' || $real === $root || str_starts_with($real, rtrim($root, '/') . '/')) {
                return $real;
            }
        }

        return null;
    }
}
