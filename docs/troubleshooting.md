# Troubleshooting

Diagnose common startup errors, HTTP status codes, and sentinel errors returned by `chunkupload` and `laravelchunkupload`.

## Error reference

Use `errors.Is` to match sentinel errors, or pass any error to `laravelchunkupload.ErrorResponse(err)` to return a safe JSON error response with the matching HTTP status code.

| Sentinel error | HTTP status | Cause | Fix |
| --- | --- | --- | --- |
| `ErrMissingFile` | 400 | Request contained no file part matching `fileField` | Confirm the multipart field name (`"file"` or `""` for the first file) and `Content-Type: multipart/form-data`. |
| `ErrInvalidChunkParams` | 400 | Non-integer, negative, or out-of-bounds chunk index, or sequential chunk arrived out of order | Verify 0-based vs 1-based indexing for the frontend library (`dzchunkindex` and `chunk` are 0-based; `flowChunkNumber`, `resumableChunkNumber`, and `chunkNumber` are 1-based). |
| `ErrInvalidUploadID` | 400 | Empty, NUL-containing, or overly long client identifier | Check that Dropzone `dzuuid`, Flow.js `flowIdentifier`, or Resumable.js `resumableIdentifier` is sent and within `Limits.MaxIdentifierLength` (default 128 bytes). |
| `ErrInvalidContentRange` | 416 | Malformed, inverted (`start > end`), out-of-range (`end >= total`), gapped, overlapping, or length-mismatched `Content-Range` header | Ensure the client sends contiguous RFC 7233 ranges whose payload byte length equals `end - start + 1` and resets from `bytes 0-...` on retry. |
| `ErrContentRangeTooLarge` | 416 | Numeric value in `Content-Range` overflows 64-bit signed integer bounds | Reject or fix the client's range calculation. |
| `ErrChunkSizeExceeded` | 413 | Single chunk exceeds `Limits.MaxChunkSize` | Reduce frontend chunk size or raise `CHUNK_UPLOAD_MAX_CHUNK_SIZE` and Laravel's `web.Limits.Uploads`. |
| `ErrTotalSizeExceeded` | 413 | Declared or accumulated file size exceeds `Limits.MaxTotalSize` | Raise `CHUNK_UPLOAD_MAX_TOTAL_SIZE` if larger uploads are intended. |
| `ErrChunkCountExceeded` | 413 | Declared or received chunk count exceeds `Limits.MaxChunks` | Increase frontend chunk size so fewer chunks are sent, or raise `CHUNK_UPLOAD_MAX_CHUNKS`. |
| `ErrAlreadyMerged` | 409 | A parallel chunk arrived after the upload was already merged and before the merged `.part` file was removed | Treat as a duplicate retry on the client, or remove the merged file via `laravelchunkupload.Store` / `save.File().Remove`. |
| `ErrMissingChunkFiles` | 500 / 409 | A parallel upload's final chunk timed out waiting for sibling chunks, or a part was deleted mid-upload | Increase `CHUNK_UPLOAD_PARALLEL_POLL_TIMEOUT` if clients upload slowly, ensure `uploads:clear` cutoff is much longer than upload duration, and confirm client sends all chunks `1..N`. |
| `ErrInvalidConfig` | Startup | Unknown storage disk, escaping `ChunksDir`, future `ClearTimestamp`, or invalid quota | Fix the `CHUNK_UPLOAD_*` environment variable or `Config` callback before booting. |

## Frequent issues

### Multipart request rejected before reaching the upload route

**Symptom:** Laravel returns HTTP 413 before your route handler executes.

**Cause:** Laravel for Go's `web.Limits.Uploads` is smaller than your chunk size plus multipart form boundary overhead.

**Fix:** Raise `web.Limits.Uploads` on the upload route (or globally) to at least `CHUNK_UPLOAD_MAX_CHUNK_SIZE` plus 1 MiB for multipart headers and form fields.

### Parallel chunks from the same upload do not find each other

**Symptom:** Every chunk reports low progress (for example 33%) and the upload never finishes, or `HasChunk` returns `false` for uploaded chunks.

**Cause:** Session cookies are not sent on every chunk request, or client IP / `User-Agent` differs across requests (for example behind an untrusted load balancer).

**Fix:** Enable cookies on your JS uploader when `CHUNK_UPLOAD_USE_SESSION=true`, configure trusted proxies in Laravel for Go so `r.IP()` is stable, or mount the `GET` probe and `POST` upload routes on the same middleware stack.

### `uploads:clear` does not appear in `schedule:list`

**Symptom:** `go run . schedule:list` does not show `uploads:clear`.

**Cause:** `CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED` is `false`, or `laravelchunkupload.New()` was not added to `laravel.Options.Packages`.

**Fix:** Include `laravelchunkupload.New()` in `laravel.Options.Packages` and keep `ScheduleEnabled` set to `true`.
