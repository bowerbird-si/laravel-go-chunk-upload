# Threat model

`laravel-go-chunk-upload` receives untrusted HTTP file uploads split into sequential or parallel chunks, persists partial chunks to a configured storage folder, merges completed uploads atomically, and periodically removes stale chunk files.

## Trust boundaries

| Trusted | Untrusted |
| --- | --- |
| Application configuration (`chunkupload.Config`, `chunkupload.Limits`, `laravelchunkupload.Config`, configured storage disk and chunks folder, clear cutoff, schedule cron, registered handlers) | HTTP headers (`Content-Range`, `User-Agent`), query parameters, multipart form fields (`dzuuid`, `flowIdentifier`, `resumableIdentifier`, chunk numbers, total counts, declared sizes), uploaded filenames (`ClientOriginalName`), client MIME types, and chunk payload bytes |
| Authenticated session IDs provided by the application's session middleware (`go.laravel.com/session`) | Client IP addresses when not behind a properly configured trusted proxy, and unauthenticated browser headers |

Adversaries:

- A remote uploader crafting malicious identifiers (`../`, `\`, NUL bytes, Unicode control/format characters, Windows reserved names, very long identifiers) or filenames attempting to write, overwrite, read, or delete files outside the chunks directory.
- A remote uploader sending oversized chunks, inflated total-size or chunk-count claims, or many small chunks attempting to exhaust disk space, inodes, memory, or file descriptors.
- A remote uploader sending malformed, negative, overflowing, inverted, out-of-range, gapped, overlapping, or payload-length-mismatched `Content-Range` headers.
- Concurrent or replayed client requests racing on chunk writes, final merges, or cleanup to corrupt merged files, trigger double-delivery of a finished upload, or cause partial merges.
- Stale or planted non-`.part` files or symlinks inside the chunks folder attempting to trick `uploads:clear` into deleting files outside the chunks folder or deleting non-chunk application files.

## Assets

- Filesystem integrity outside the configured chunks directory: chunk writes, merges, and stale-chunk cleanup must never read, write, rename, or delete outside the chunks root.
- Integrity of assembled uploads: merged files must contain exact chunks in order with verified byte counts; partial or overlapping uploads must fail closed and never appear as finished uploads.
- Disk, inode, memory, and goroutine availability: quotas (`MaxChunkSize`, `MaxTotalSize`, `MaxChunks`) must be enforced before writing chunk bytes to permanent paths, and streaming must use bounded buffers.
- Isolation between concurrent uploads: separate sessions, clients, handlers, or upload IDs must not collide on disk or corrupt each other during parallel upload or merge.
- Confidentiality of server paths and upload payloads: raw upload bytes and host filesystem paths must not leak into client-facing error messages or logs.

## Threats and mitigations

| Threat | Mitigation | Where |
| --- | --- | --- |
| Path traversal or path corruption via client chunk IDs, filenames, or chunk numbers | Client-supplied identifiers and filenames never become filesystem path components. On-disk upload directories and merged file paths are derived exclusively from the lowercase hex SHA-256 digest of a length-prefixed canonical upload key (`<chunksDir>/<hex[0:4]>/<hex[4:36]>/<hex[36:64]>`), and parallel part filenames are strictly validated positive decimal integers (`<n>.part`). `LocalStore` opens the chunks root with `os.Root`, blocking symlink escapes and `..` traversal at the OS level. `DiskStore` delegates to `go.laravel.com/storage.Disk` and validates every relative path stays inside the configured chunks folder. | `naming.go`, `storage.go`, `laravelchunkupload/store.go` |
| Disk, memory, or inode exhaustion via oversized chunks, huge totals, or excessive chunk counts | `Limits` enforces finite defaults (`MaxChunkSize = 10 MiB`, `MaxTotalSize = 500 MiB`, `MaxChunks = 1000`). Declared chunk/total sizes and chunk counts are validated before writing. Incoming chunk streams are copied through `io.LimitReader(src, MaxChunkSize+1)` to a temporary file and discarded on overflow before committing. Cumulative upload size is checked under the per-upload lock before committing each chunk and again during streaming merge. | `config.go`, `handler.go`, `receiver.go`, `storage.go` |
| Overlapping, out-of-range, gapped, inverted, overflowing, or mismatched `Content-Range` headers | `ParseContentRange` requires anchored RFC 7233 syntax (`bytes <start>-<end>/<total>`), parses 64-bit integers with overflow detection (`ErrContentRangeTooLarge`), and rejects `total <= 0`, `start > end`, `end >= total`, or ranges exceeding `MaxChunkSize`/`MaxTotalSize`. Under the per-upload lock, `ChunkSave` verifies the uploaded byte length equals `end - start + 1`, enforces exact contiguous offset progression (`existingSize == start`, resetting only on `start == 0`), and checks that the final file size equals `total`. | `request.go`, `handler.go`, `receiver.go` |
| Race conditions, duplicate merges, or partial files during parallel uploads | Every chunk write, completion check, and merge acquires a per-upload lock (in-process mutex plus Unix `flock` / lockfile on `LocalStore`). Individual chunks and the final merged file are written to unique temporary files, synced, and atomically renamed into place. Merge verifies every chunk index `1..totalChunks` is present, streams in strict numeric order `1..totalChunks`, and marks the upload completed under lock so at most one concurrent request receives `Finished() == true`. | `storage.go`, `lock_unix.go`, `receiver.go` |
| Stale cleanup deleting files outside the chunks folder or deleting non-chunk files | `Config.Validate` rejects empty, absolute, or escaping `ChunksDir` values and future clear timestamps. `ChunkStorage.OldChunkFiles` and `Clear` scan strictly within `ChunksDir` via `os.Root` (checking `Lstat` regular files, never following symlinks), delete only `.part` files whose modification time is strictly before the cutoff, and prune only empty ancestor directories strictly beneath `ChunksDir` (never deleting `ChunksDir` itself or directories with unrelated files). | `config.go`, `storage.go`, `laravelchunkupload/command.go` |
| Parser crashes or panics on hostile headers, query parameters, or clear timestamps | Native Go fuzz targets exercise `ParseContentRange`, `ParseClearTimestamp`, `CreateChunkFileName`, `DeriveStorageKey`, and `HandlerFactory.Detect` with strict safety invariants. | `fuzz_test.go` |
| Information disclosure in HTTP responses or logs | Errors expose static sentinel kinds and structured messages without raw uploaded bytes or absolute host filesystem paths. Optional debug logging (`LoggingEnabled`, default `false`) logs only static event names, handler kinds, progress counts, and hashed upload keys. | `errors.go`, `receiver.go`, `laravelchunkupload/receiver.go` |

## Assumptions

- Applications enforce authentication, authorization, rate limiting, and post-assembly file validation (MIME sniffing, virus scanning, destination storage permissions) before serving or processing assembled files.
- When `UseSessionForName` is disabled or no session middleware runs on an upload route, chunk isolation falls back to client IP plus User-Agent and the client-supplied upload identifier; applications behind reverse proxies should configure trusted proxies so `Request.IP()` reflects the real client address.
- `Laravel` for Go's `web.Limits.Uploads` should be configured at least as large as `CHUNK_UPLOAD_MAX_CHUNK_SIZE` (plus multipart overhead) so valid chunks are not rejected before reaching the receiver.

## Pre-release verification

Before releasing, run the independent `review-port` audit, the independent security review, all parity, concurrency (`-race`), and security tests, and the Go fuzz targets over their seed corpora.
