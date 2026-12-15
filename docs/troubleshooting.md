# Troubleshooting

Diagnose common startup errors, HTTP status codes, and sentinel errors returned by `chunkupload` and `laravelchunkupload`.

## Error reference

Use `errors.Is` to match sentinel errors, or pass any error to `laravelchunkupload.ErrorResponse(err)` to return a safe JSON error response with the matching HTTP status code.

| Sentinel error | HTTP status | Cause | Fix |
| --- | --- | --- | --- |
| `ErrMissingFile` | 400 | Request contained no file part matching `fileField` | Confirm the multipart field name (`"file"` or `""` for the first file) and `Content-Type: multipart/form-data`. |
| `ErrInvalidChunkParams` | 400 / 409 | Non-integer, negative, or out-of-bounds chunk index, changed `totalChunks` or declared total size mid-upload, conflicting chunk retry payload, or out-of-order sequential chunk | Verify 0-based vs 1-based indexing (`dzchunkindex` and `chunk` are 0-based; `flowChunkNumber`, `resumableChunkNumber`, and `chunkNumber` are 1-based) and keep upload metadata immutable across chunks. |
| `ErrInvalidUploadID` | 400 | Empty, NUL-containing, or overly long client identifier | Check that Dropzone `dzuuid`, Flow.js `flowIdentifier`, or Resumable.js `resumableIdentifier` is sent and within `Limits.MaxIdentifierLength` (default 128 bytes). |
| `ErrInvalidContentRange` | 416 | Malformed or duplicate `Content-Range` header on `Receive()`, or inverted (`start > end`), out-of-range (`end >= total`), gapped, overlapping, conflicting offset-zero, or length-mismatched range | Send a single contiguous RFC 7233 `Content-Range` header whose payload byte length equals `end - start + 1`. Note that `HandlerFactory.DetectKind` preserves PHP's `SingleUploadHandler` fallback on malformed syntax, while `FileReceiver.Receive()` fails closed with HTTP 416. |
| `ErrContentRangeTooLarge` | 416 | Numeric value in `Content-Range` overflows 64-bit signed integer bounds | Reject or fix the client's range calculation. |
| `ErrChunkSizeExceeded` | 413 | Single chunk or whole multipart request body exceeds `Limits.MaxChunkSize` (plus 1 MiB multipart overhead) | Reduce frontend chunk size or raise `CHUNK_UPLOAD_MAX_CHUNK_SIZE` and Laravel's `web.Limits.Uploads`. |
| `ErrTotalSizeExceeded` | 413 | Declared or accumulated file size exceeds `Limits.MaxTotalSize` | Raise `CHUNK_UPLOAD_MAX_TOTAL_SIZE` if larger uploads are intended. |
| `ErrChunkCountExceeded` | 413 | Declared or received chunk count exceeds `Limits.MaxChunks` | Increase frontend chunk size so fewer chunks are sent, or raise `CHUNK_UPLOAD_MAX_CHUNKS`. |
| `ErrAlreadyMerged` | 409 | A chunk arrived after the upload already completed (completion state persists in `.state` until `uploads:clear` expires it) | Treat as a duplicate retry on the client, or start a new upload with a fresh upload identifier. |
| `ErrMissingChunkFiles` | 409 / 500 | A parallel upload's final chunk timed out waiting for sibling chunks (the timed-out final chunk is rolled back so `HasChunk` returns `false` and the client can retry), or a part was deleted mid-upload | Retry the final chunk after sibling chunks finish, increase `CHUNK_UPLOAD_PARALLEL_POLL_TIMEOUT` if clients upload slowly, and ensure `uploads:clear` cutoff is much longer than upload duration. |
| `ErrInvalidPath` | 400 / 500 | Traversal segment, invalid destination path in `StoreAs`, or a symlinked `ChunksDir` component | Pass a clean relative directory and single-segment filename to `StoreAs`, and ensure `ChunksDir` contains no symlinks. |
| `ErrInvalidConfig` | Startup | Unknown storage disk, escaping `ChunksDir`, future `ClearTimestamp`, or out-of-range quota | Fix the `CHUNK_UPLOAD_*` environment variable or `Config` callback before booting. |

## Frequent issues

### Multipart request rejected before reaching the upload route

**Symptom:** Laravel returns HTTP 413 before your route handler executes.

**Cause:** Laravel for Go's `web.Limits.Uploads` (default 16 MiB) or `laravelchunkupload.LimitMiddleware()` is smaller than your chunk size plus multipart form boundary overhead.

**Fix:** Keep frontend chunks within `CHUNK_UPLOAD_MAX_CHUNK_SIZE`, attach `laravelchunkupload.LimitMiddleware()`, and if `CHUNK_UPLOAD_MAX_CHUNK_SIZE` exceeds 15 MiB, raise `web.Limits.Uploads` on the upload route to at least `CHUNK_UPLOAD_MAX_CHUNK_SIZE + 1 MiB`.

### Parallel chunks from the same upload do not find each other

**Symptom:** Every chunk reports low progress (for example 33%) and the upload never finishes, or `HasChunk` returns `false` for uploaded chunks.

**Cause:** Session cookies are not sent on every chunk request, `OwnerID` differs between `POST` and `GET` routes, or client IP / `User-Agent` differs across requests (for example behind an untrusted load balancer).

**Fix:** Pass the same authenticated user ID to both `chunkupload.WithOwnerID` and `laravelchunkupload.HasChunkForOwner`, enable cookies when `CHUNK_UPLOAD_USE_SESSION=true`, or configure trusted proxies in Laravel for Go so `r.IP()` is stable.

### `uploads:clear` does not appear in `schedule:list`

**Symptom:** `go run . schedule:list` does not show `uploads:clear`.

**Cause:** `CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED` is `false`, or `laravelchunkupload.New()` was not added to `laravel.Options.Packages`.

**Fix:** Include `laravelchunkupload.New()` in `laravel.Options.Packages` and keep `ScheduleEnabled` set to `true`.
