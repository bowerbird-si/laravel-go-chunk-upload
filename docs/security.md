# Security

Understand the trust boundaries, path containment, quota enforcement, range validation, and cleanup safeguards built into `laravel-go-chunk-upload`, plus the controls your application must still provide.

## Trust boundaries

Every incoming HTTP header (`Content-Range`, `User-Agent`), query parameter, form field (`dzuuid`, `flowIdentifier`, `resumableIdentifier`, chunk numbers, declared sizes), original filename, client MIME type, and chunk payload is untrusted input. Only your application's `Config`, `Limits`, storage disk configuration, and authenticated session IDs are trusted.

The complete threat model lives in [design/threat-model.md](../design/threat-model.md).

## What the package enforces

- **Hash-derived storage paths:** Client identifiers, filenames, and session strings never become filesystem path segments. Upload directories and merged `.part` paths are derived from the lowercase 64-character SHA-256 hex digest of a length-prefixed canonical upload key (`<chunksDir>/<hex[0:4]>/<hex[4:36]>/<hex[36:64]>`). Parallel chunk filenames are strictly validated positive decimal integers (`<n>.part`).
- **Directory containment:** `chunkupload.LocalStore` opens the configured chunks folder through Go's `os.Root`, blocking `..` traversal and symlink escapes at the operating system level. `laravelchunkupload.DiskStore` validates every relative path with `CleanRelativePath` and prefixes every operation with the validated `ChunksDir` before calling `storage.Disk`.
- **Quotas enforced before writing:** `Limits` enforces finite defaults (`MaxChunkSize = 10 MiB`, `MaxTotalSize = 500 MiB`, `MaxChunks = 1000`, `MaxIdentifierLength = 128`, `MaxFilenameLength = 255`). Declared sizes and chunk counts are checked before storage access; chunk bodies are read through `io.LimitReader(src, MaxChunkSize+1)` into a temporary file and discarded on overflow before committing; cumulative size is re-checked under the per-upload lock before every chunk commit and during final merge.
- **Strict RFC 7233 `Content-Range` validation:** `ParseContentRange` requires anchored `bytes <start>-<end>/<total>` syntax, rejects 64-bit overflows (`ErrContentRangeTooLarge`), rejects `total <= 0`, `start > end`, and `end >= total`, enforces exact payload byte length (`end - start + 1`), rejects overlapping (`start < received`) and gapped (`start > received`) ranges, and enforces `MaxChunks` against tiny-chunk floods.
- **Atomic, race-safe merges:** Every chunk write and merge acquires a per-upload lock (in-process mutex plus Unix `flock` on `LocalStore`). Chunks and merged files are written to temporary files, flushed, and atomically renamed into place so concurrent readers never observe partial files and at most one concurrent request delivers `IsFinished() == true`.
- **Scoped stale cleanup:** `Config.Validate` rejects empty, absolute, or escaping `ChunksDir` paths and future `ClearTimestamp` values. `ChunkStorage.Clear` and `uploads:clear` walk strictly inside `ChunksDir`, ignore symlinks via `Lstat`, delete only `.part` files older than the cutoff, and prune only empty ancestor directories strictly beneath `ChunksDir`.
- **No sensitive leaks in errors or logs:** `ErrorResponse` returns fixed public messages without host paths or raw upload bytes. Debug logging is off by default and emits only handler kinds, hashed keys, and chunk counts.

## What your application must still do

- **Authenticate and authorize upload routes:** Require user authentication and permission checks on both `POST` upload and `GET` chunk-probe routes.
- **Rate-limit upload endpoints:** Limit requests per user or IP to protect disk bandwidth and IOPS from high-frequency chunk traffic.
- **Never trust `ClientOriginalName` or `ClientMimeType`:** Store completed uploads under generated names (`laravelchunkupload.Store` generates a 40-character random filename), sniff file contents before serving, and scan uploads with an antivirus scanner if appropriate.
- **Keep chunks off public disks:** Store temporary chunks on a private disk (such as `local`), never on a publicly served disk or web root.
- **Configure trusted proxies:** When running behind a reverse proxy and using IP-based fallback scoping, configure Laravel's trusted proxies so `r.IP()` reflects the real client address.

## Reporting a vulnerability

Report security issues privately following [SECURITY.md](../SECURITY.md).
