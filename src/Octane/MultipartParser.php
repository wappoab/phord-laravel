<?php

namespace Phord\Laravel\Octane;

use Illuminate\Http\UploadedFile;

/**
 * Pure-userland multipart/form-data parser.
 *
 * Normally PHP's SAPI parses multipart bodies into $_POST/$_FILES, but in worker
 * mode the body arrives as a raw frame and the framework never parses it. This
 * reconstructs the fields and file uploads so $request->input() / $request->file()
 * work. Parsing is byte-safe (substr/explode, not regex over the body) so binary
 * file contents survive intact.
 *
 * It follows PHP's own rfc1867 handler (php-src main/rfc1867.c) and
 * php_register_variable_ex() (main/php_variables.c): the same field-name
 * resolution, the same rejection of malformed upload names, and the same
 * max_input_vars / max_file_uploads / max_multipart_body_parts limits — the
 * worker is long-lived, so an unbounded body must not be able to grow it.
 *
 * Temp files created for uploads are tracked and removed by cleanup() after each
 * request (there's no SAPI to clean them up for us).
 *
 * Laravel-specific: it constructs Illuminate UploadedFile instances, so it lives
 * in phord/laravel rather than core.
 */
class MultipartParser
{
    /** @var string[] temp file paths created for the current request */
    private static array $tempFiles = [];

    /**
     * Extract the boundary token from a multipart Content-Type header.
     */
    public static function boundary(string $contentType): ?string
    {
        if (preg_match('/boundary=(?:"([^"]+)"|([^;,\s]+))/i', $contentType, $m)) {
            return $m[1] !== '' ? $m[1] : $m[2];
        }

        return null;
    }

    /**
     * Parse a multipart body into [fields, files], where files are
     * Illuminate UploadedFile instances (constructed in "test" mode so they can
     * be moved/stored without a real SAPI upload).
     *
     * $limits overrides the php.ini limits (max_input_vars, max_file_uploads,
     * max_multipart_body_parts, file_uploads); they are PHP_INI_PERDIR, so this
     * is the only way to vary them at runtime (tests).
     *
     * @param  array<string, int|bool>  $limits
     * @return array{0: array, 1: array}
     */
    public static function parse(string $body, string $boundary, array $limits = []): array
    {
        $maxInputVars = (int) ($limits['max_input_vars'] ?? self::iniInt('max_input_vars', 1000));
        $uploadsLeft = (int) ($limits['max_file_uploads'] ?? self::iniInt('max_file_uploads', 20));
        $partsLeft = (int) ($limits['max_multipart_body_parts'] ?? self::iniInt('max_multipart_body_parts', -1));
        $fileUploads = (bool) ($limits['file_uploads'] ?? self::iniBool('file_uploads', true));

        if ($partsLeft < 0) {
            $partsLeft = $maxInputVars + $uploadsLeft;
        }
        $partsLimit = $partsLeft;

        $delimiter = '--' . $boundary;
        $fields = [];
        $files = [];
        $varCount = 0;
        $anonymousIndex = 0;
        $pos = 0;

        while (($pos = self::findBoundary($body, $pos, $delimiter)) !== null) {
            [$headers, $pos] = self::readHeaders($body, $pos);

            $disposition = $headers['content-disposition'] ?? null;
            if ($disposition === null) {
                $pos = self::skipBody($body, $pos, $delimiter);

                continue;
            }

            // CVE-2023-0662 mitigation: past the limit PHP stops parsing the body.
            if (--$partsLeft < 0) {
                error_log("PHP Warning: Multipart body parts limit exceeded {$partsLimit}. To increase the limit change max_multipart_body_parts in php.ini.");
                break;
            }

            [$name, $filename] = self::dispositionParams($disposition);

            if ($filename === null && $name !== null) {
                [$value, $pos] = self::readBody($body, $pos, $delimiter);

                // Plain field: PHP counts it against max_input_vars and ignores
                // the rest once over the limit (but keeps reading uploads).
                if (++$varCount <= $maxInputVars) {
                    self::assign($fields, $name, $value);
                } elseif ($varCount === $maxInputVars + 1) {
                    error_log("PHP Warning: Input variables exceeded {$maxInputVars}. To increase the limit change max_input_vars in php.ini.");
                }

                continue;
            }

            $skipUpload = false;
            if (! $fileUploads) {
                $skipUpload = true;
            } elseif ($uploadsLeft <= 0) {
                $skipUpload = true;
                if ($uploadsLeft === 0) {
                    $uploadsLeft--;
                    error_log('PHP Warning: Maximum number of allowable file uploads has been exceeded');
                }
            }

            if ($name === null && $filename === null) {
                // "File Upload Mime headers garbled": PHP stops parsing here.
                break;
            }

            $name ??= (string) $anonymousIndex++;

            if ($skipUpload || ! self::validUploadName($name)) {
                $pos = self::skipBody($body, $pos, $delimiter);

                continue;
            }

            if ($filename === '') {
                // No file chosen: PHP registers UPLOAD_ERR_NO_FILE (no temp file,
                // max_file_uploads untouched), which Symfony's FileBag turns into
                // null and Laravel's filterFiles() then drops. A null placeholder
                // gives the same result: it overwrites like PHP's entry would and
                // is pruned below.
                self::assign($files, $name, null);
                $pos = self::skipBody($body, $pos, $delimiter);

                continue;
            }

            [$partBody, $pos, $terminated] = self::readBody($body, $pos, $delimiter);
            $uploadsLeft--; // PHP counts the upload once it opens the temp file
            $type = $headers['content-type'] ?? null;

            if (! $terminated) {
                // "Missing mime boundary at the end of the data": PHP cancels the
                // upload (UPLOAD_ERR_PARTIAL) and removes its temp file; FileBag
                // then builds an UploadedFile with an empty path.
                self::assign($files, $name, new UploadedFile('', $filename, $type, UPLOAD_ERR_PARTIAL, false));

                continue;
            }

            $tmp = tempnam(sys_get_temp_dir(), 'phord-up-');
            if ($tmp === false || file_put_contents($tmp, $partBody) !== strlen($partBody)) {
                if ($tmp !== false) {
                    @unlink($tmp);
                }
                self::assign($files, $name, new UploadedFile('', $filename, $type, UPLOAD_ERR_CANT_WRITE, false));

                continue;
            }
            self::$tempFiles[] = $tmp;

            $upload = new UploadedFile(
                $tmp,
                $filename,
                $type,
                UPLOAD_ERR_OK,
                true, // test mode: not a real SAPI upload
            );

            self::assign($files, $name, $upload);
        }

        // What Laravel's Request::filterFiles() does to php-fpm's files (in
        // Request::capture()): drop the nulls left by "no file" entries and any
        // arrays that end up empty.
        return [$fields, self::filterFiles($files)];
    }

    /**
     * Laravel's Request::filterFiles(): remove empty values, recursively.
     */
    private static function filterFiles(array $files): array
    {
        foreach ($files as $key => $file) {
            if (is_array($file)) {
                $files[$key] = $file = self::filterFiles($file);
            }

            if (empty($file)) {
                unset($files[$key]);
            }
        }

        return $files;
    }

    /**
     * Remove temp files created while parsing the current request.
     */
    public static function cleanup(): void
    {
        foreach (self::$tempFiles as $path) {
            if (is_file($path)) {
                @unlink($path);
            }
        }

        self::$tempFiles = [];
    }

    /**
     * rfc1867's find_boundary(): read lines (LF-terminated, one trailing CR
     * stripped) from $pos until one is exactly the delimiter. Returns the offset
     * just past that line, or null at the end of the body — which is also how
     * the closing `--B--` line ends parsing.
     */
    private static function findBoundary(string $body, int $pos, string $delimiter): ?int
    {
        $len = strlen($body);

        while ($pos < $len) {
            [$line, $pos] = self::line($body, $pos);
            if ($line === $delimiter) {
                return $pos;
            }
        }

        return null;
    }

    /**
     * One line from $pos: up to the next LF, minus one CR before it; null for
     * an unterminated last line.
     *
     * @return array{0: ?string, 1: int} [line, offset after the LF]
     */
    private static function line(string $body, int $pos): array
    {
        $lf = strpos($body, "\n", $pos);
        if ($lf === false) {
            // get_line() returns nothing for an unterminated last line.
            return [null, strlen($body)];
        }

        $end = $lf > $pos && $body[$lf - 1] === "\r" ? $lf - 1 : $lf;

        return [substr($body, $pos, $end - $pos), $lf + 1];
    }

    /**
     * rfc1867's multipart_buffer_headers(): header lines up to the blank line.
     * Only Content-Disposition and Content-Type are kept, the first of each wins,
     * and a line starting with whitespace (or without a colon) continues the
     * previous kept header. Every other header is dropped as it is read, so
     * a part with millions of junk header lines costs no memory.
     *
     * @return array{0: array<string, string>, 1: int} [headers, offset of the body]
     */
    private static function readHeaders(string $body, int $pos): array
    {
        $headers = [];
        $key = null;
        $len = strlen($body);

        while ($pos < $len) {
            [$line, $pos] = self::line($body, $pos);
            if ($line === null || $line === '') {
                break;
            }

            $colon = ctype_space($line[0]) ? false : strpos($line, ':');

            if ($colon !== false) {
                $name = strtolower(substr($line, 0, $colon));
                $key = null;

                if (($name === 'content-disposition' || $name === 'content-type') && ! isset($headers[$name])) {
                    $key = $name;
                    $headers[$key] = ltrim(substr($line, $colon + 1), " \t\n\r\v\f");
                }
            } elseif ($key !== null) {
                $headers[$key] .= $line;
            }
        }

        return [$headers, $pos];
    }

    /**
     * rfc1867's multipart_buffer_read(): the part body runs up to the next
     * "\n--boundary" (a boundary only counts at a line start), minus one CR
     * before it; without one it runs to the end of the body and is not
     * terminated (for an upload: UPLOAD_ERR_PARTIAL).
     *
     * @return array{0: string, 1: int, 2: bool} [body, offset of the boundary line, terminated]
     */
    private static function readBody(string $body, int $pos, string $delimiter): array
    {
        $next = strpos($body, "\n" . $delimiter, $pos);
        if ($next === false) {
            return [substr($body, $pos), strlen($body), false];
        }

        $end = $next > $pos && $body[$next - 1] === "\r" ? $next - 1 : $next;

        return [substr($body, $pos, $end - $pos), $next + 1, true];
    }

    /**
     * Offset of the next boundary line, without copying the part body. PHP
     * passes over a skipped part with find_boundary()'s line scan, so a
     * boundary line starting right at $pos counts (the LF before it ended the
     * headers) — unlike readBody(), which must not look behind $pos.
     */
    private static function skipBody(string $body, int $pos, string $delimiter): int
    {
        $next = strpos($body, "\n" . $delimiter, max(0, $pos - 1));

        return $next === false ? strlen($body) : $next + 1;
    }

    private static function iniInt(string $key, int $default): int
    {
        $value = ini_get($key);

        return $value === false ? $default : (int) $value;
    }

    private static function iniBool(string $key, bool $default): bool
    {
        $value = ini_get($key);

        // "Off" in php.ini reads back as "" (and "On" as "1").
        return $value === false ? $default : filter_var($value, FILTER_VALIDATE_BOOLEAN);
    }

    /**
     * The `name` and `filename` parameters of a Content-Disposition value, parsed
     * like rfc1867 does (php_ap_getword / php_ap_getword_conf): parameters split
     * on `;` outside quotes, keys case-insensitive, values quoted ("…" or '…',
     * with \" and \\ escapes) or a bare token up to whitespace. The last
     * occurrence of a parameter wins.
     *
     * @return array{0: ?string, 1: ?string} [name, filename]
     */
    private static function dispositionParams(string $disposition): array
    {
        $name = $filename = null;
        $cd = ltrim($disposition, " \t\n\r\v\f");
        $pos = 0;
        $len = strlen($cd);

        while ($pos < $len) {
            [$pair, $pos] = self::getword($cd, $pos, ';');
            while ($pos < $len && ctype_space($cd[$pos])) {
                $pos++;
            }

            if (! str_contains($pair, '=')) {
                continue;
            }

            [$key, $valuePos] = self::getword($pair, 0, '=');
            $key = strtolower($key);

            if ($key === 'name') {
                $name = self::getwordConf(substr($pair, $valuePos));
            } elseif ($key === 'filename') {
                $filename = self::getwordConf(substr($pair, $valuePos));
            }
        }

        return [$name, $filename];
    }

    /**
     * php_ap_getword(): the text from $pos up to $stop, skipping over quoted
     * runs; returns it and the offset after the stop character(s).
     *
     * @return array{0: string, 1: int}
     */
    private static function getword(string $str, int $pos, string $stop): array
    {
        $len = strlen($str);
        $p = $pos;

        while ($p < $len && $str[$p] !== $stop) {
            $quote = $str[$p];
            if ($quote === '"' || $quote === "'") {
                $p++;
                while ($p < $len && $str[$p] !== $quote) {
                    $p += $str[$p] === '\\' && $p + 1 < $len && $str[$p + 1] === $quote ? 2 : 1;
                }
                if ($p < $len) {
                    $p++;
                }
            } else {
                $p++;
            }
        }

        if ($p >= $len) {
            return [substr($str, $pos), $len];
        }

        $word = substr($str, $pos, $p - $pos);
        while ($p < $len && $str[$p] === $stop) {
            $p++;
        }

        return [$word, $p];
    }

    /**
     * php_ap_getword_conf() + substring_conf(): a parameter value, quoted or a
     * bare token, with backslash escapes for `\\` (and the quote, when quoted).
     */
    private static function getwordConf(string $str): string
    {
        $str = ltrim($str, " \t\n\r\v\f");
        if ($str === '') {
            return '';
        }

        $quote = null;
        if ($str[0] === '"' || $str[0] === "'") {
            $quote = $str[0];
            $str = substr($str, 1);
        } else {
            $str = substr($str, 0, strcspn($str, " \t\n\r\v\f"));
        }

        $out = '';
        $len = strlen($str);
        for ($i = 0; $i < $len && $str[$i] !== $quote; $i++) {
            if ($str[$i] === '\\' && $i + 1 < $len && ($str[$i + 1] === '\\' || ($quote !== null && $str[$i + 1] === $quote))) {
                $out .= $str[++$i];
            } else {
                $out .= $str[$i];
            }
        }

        return $out;
    }

    /**
     * rfc1867's "never repair potential malicious user input" check: an upload
     * name's brackets must balance, never close more than they opened, and a
     * `]` may only be followed by `[` or the end. Anything else (`a[b`,
     * `a[b]c`, `a[b]c]`, `a]`, `a[[b]]`) is dropped, not repaired.
     */
    private static function validUploadName(string $name): bool
    {
        $depth = 0;
        $len = strlen($name);

        for ($i = 0; $i < $len && $name[$i] !== "\0"; $i++) {
            if ($name[$i] === '[') {
                $depth++;
            } elseif ($name[$i] === ']') {
                $depth--;
                if ($i + 1 < $len && $name[$i + 1] !== "\0" && $name[$i + 1] !== '[') {
                    return false;
                }
            }

            if ($depth < 0) {
                return false;
            }
        }

        return $depth === 0;
    }

    /**
     * Register a value the way PHP fills $_POST / $_FILES: the name is resolved
     * with php_register_variable_ex() semantics (the same code path as
     * parse_str()), so `a[]` appends, `a[0]` / `a[b][c]` nest, `a.b` becomes
     * `a_b`, and malformed names degrade exactly as PHP's do.
     *
     * Uploads land as the nested UploadedFile tree that Symfony's FileBag
     * builds from $_FILES (FileBag accepts that tree directly, and
     * $request->file('a.b.c') walks it). PHP registers an upload as
     * `base[name]<rest>`, which for a name that passed validUploadName()
     * resolves to the same key path as a plain field.
     */
    private static function assign(array &$bag, string $name, mixed $value): void
    {
        $path = self::keyPath($name, $tooDeep, $original);

        if ($tooDeep) {
            // PHP drops the whole variable (and anything already registered under
            // its base name) when max_input_nesting_level is exceeded.
            unset($bag[$path[0]]);

            return;
        }

        if ($path !== null) {
            self::assignPath($bag, $path, $value, $original);
        }
    }

    /**
     * Resolve a form field name into the key path PHP would register it under,
     * mirroring php_register_variable_ex() in php-src main/php_variables.c:
     *
     *   - leading spaces are skipped; in the base name (before the first `[`)
     *     ` ` and `.` become `_`; an empty base name drops the variable;
     *   - each `[...]` is one level; `[]` (null in the path) appends, and so does
     *     an index of a single whitespace char (`a[ ]`) — PHP skips one
     *     whitespace char before looking for `]`, but keeps it in a real key
     *     (`a[ b]` → " b");
     *   - anything after a `]` that is not another `[` is ignored (`a[b]c` → a[b]);
     *   - an unterminated first `[` is not an index: it becomes `_` and ` `, `.`,
     *     `[` in the rest become `_` (`a[b.c` → `a_b_c`); an unterminated later
     *     `[` is ignored (`a[b][c` → a[b]);
     *   - more levels than max_input_nesting_level drops the variable ($tooDeep).
     *
     * $original receives the name as PHP compares it in
     * php_is_forbidden_variable_name() (leading spaces skipped).
     *
     * @return list<string|null>|null  null when PHP would not register the name
     */
    private static function keyPath(string $name, ?bool &$tooDeep = false, ?string &$original = null): ?array
    {
        $tooDeep = false;

        // C strings: PHP never sees anything past a NUL byte.
        $nul = strpos($name, "\0");
        if ($nul !== false) {
            $name = substr($name, 0, $nul);
        }

        $name = ltrim($name, ' ');
        $original = $name;
        $len = strlen($name);
        $open = strpos($name, '[');

        $base = strtr($open === false ? $name : substr($name, 0, $open), ' .', '__');
        if ($base === '') {
            return null;
        }
        if ($open === false) {
            return [$base];
        }

        $maxNesting = self::iniInt('max_input_nesting_level', 64);
        $path = [$base];
        $pos = $open; // at a '['
        $level = 0;

        while (true) {
            if (++$level > $maxNesting) {
                $tooDeep = true;

                return [$base];
            }

            $start = $pos + 1;
            $probe = $start;
            if ($probe < $len && ctype_space($name[$probe])) {
                $probe++;
            }

            if ($probe < $len && $name[$probe] === ']') {
                $path[] = null;
                $close = $probe;
            } else {
                $close = strpos($name, ']', $probe);

                if ($close === false) {
                    if ($level === 1) {
                        return [$base . '_' . strtr(substr($name, $start), ' .[', '___')];
                    }

                    return $path;
                }

                $path[] = substr($name, $start, $close - $start);
            }

            $pos = $close + 1;
            if ($pos >= $len || $name[$pos] !== '[') {
                return $path;
            }
        }
    }

    /**
     * Write $value at $path, creating intermediate arrays (and replacing a
     * scalar that is in the way, as PHP does). A null segment appends.
     *
     * Like PHP, a key that mangling turned into a `__Host-` / `__Secure-`
     * prefix the original name did not have stops the registration there
     * (php_is_forbidden_variable_name); arrays already created on the way stay.
     *
     * @param  list<string|null>  $path
     */
    private static function assignPath(array &$bag, array $path, mixed $value, string $original): void
    {
        $node = &$bag;
        $last = array_pop($path);

        foreach ($path as $key) {
            if ($key === null) {
                $node[] = [];
                $key = array_key_last($node);
            } else {
                if (self::forbidden($key, $original)) {
                    return;
                }
                if (! isset($node[$key]) || ! is_array($node[$key])) {
                    $node[$key] = [];
                }
            }

            $node = &$node[$key];
        }

        if ($last === null) {
            $node[] = $value;
        } elseif (! self::forbidden($last, $original)) {
            $node[$last] = $value;
        }
    }

    private static function forbidden(string|int $key, string $original): bool
    {
        foreach (['__Host-', '__Secure-'] as $prefix) {
            if (str_starts_with((string) $key, $prefix) && ! str_starts_with($original, $prefix)) {
                return true;
            }
        }

        return false;
    }
}
