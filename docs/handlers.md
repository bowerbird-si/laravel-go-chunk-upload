# Handlers

`HandlerFactory` inspects incoming request headers, query parameters, and multipart form fields in a fixed priority order to select the matching upload protocol, falling back to `SingleHandler`.

## Detection priority order

`chunkupload.DefaultHandlerFactory()` checks handlers in this exact order:

| Priority | Go handler | `HandlerKind` | Frontend library | Mode | Final chunk required |
| --- | --- | --- | --- | --- | --- |
| 1 | `ContentRangeHandler` | `content-range` | Blueimp / jQuery-File-Upload (RFC 7233) | Sequential | Yes |
| 2 | `ChunksInRequestHandler` | `chunks-in-request` | Plupload | Sequential | Yes |
| 3 | `FlowJSHandler` | `flow-js` | Flow.js (ng-flow) | Parallel | Yes |
| 4 | `ResumableJSHandler` | `resumable-js` | Resumable.js | Parallel | Yes |
| 5 | `DropZoneHandler` | `dropzone` | Dropzone.js | Parallel | No |
| 6 | `ChunksInRequestSimpleHandler` | `chunks-in-request-simple` | simple-uploader | Sequential | Yes |
| 7 | `NgFileUploadHandler` | `ng-file-upload` | ng-file-upload | Sequential | Yes |
| Fallback | `SingleHandler` | `single` | Standard multipart upload | Single | Yes |

## Protocol inputs

- **Content-Range (`ContentRangeHandler`)**: reads the `Content-Range: bytes <start>-<end>/<total>` HTTP header. Requires `total > 0`, `0 <= start <= end < total`, exact payload length matching `end - start + 1`, and contiguous offset progression (`start == receivedBytes`, resetting on `start == 0`).
- **Plupload (`ChunksInRequestHandler`)**: reads 0-indexed `chunk` and total `chunks`. Starting chunk 0 resets any prior incomplete sequential upload for that key.
- **Flow.js (`FlowJSHandler`)**: reads 1-indexed `flowChunkNumber`, `flowTotalChunks`, and `flowIdentifier` (plus optional `flowTotalSize` and `flowCurrentChunkSize`). When the final chunk arrives before sibling parallel chunks commit, the receiver polls up to `ParallelPollTimeout` (default `500ms`) in `ParallelPollInterval` (default `100ms`) steps before failing closed with `ErrMissingChunkFiles`.
- **Resumable.js (`ResumableJSHandler`)**: reads 1-indexed `resumableChunkNumber`, `resumableTotalChunks`, and `resumableIdentifier` from either URL query parameters or form fields. Shares the same parallel polling and atomic merge flow as Flow.js.
- **Dropzone.js (`DropZoneHandler`)**: reads `dzuuid`, 0-indexed `dzchunkindex`, and `dztotalchunkcount` (plus optional `dztotalfilesize` and `dzchunksize`). Because `RequiresFinalChunkOnLastChunk()` is `false`, whichever concurrent chunk brings the upload to 100% merges atomically and returns `IsFinished() == true`.
- **simple-uploader (`ChunksInRequestSimpleHandler`)**: reads 1-indexed `chunkNumber` and `totalChunks`.
- **ng-file-upload (`NgFileUploadHandler`)**: reads 0-indexed `_chunkNumber`, `_totalSize`, `_chunkSize`, and `_currentChunkSize`. Non-digit strings fall back to `SingleHandler`, while negative counts or `_chunkSize < _currentChunkSize` return `ErrInvalidChunkParams`.

## Save responses

`save.Response()` builds the `chunkupload.SaveResponse` JSON payload expected by JavaScript uploaders:

- Partial chunks return `{"status": true, "done": <percentage>}`.
- Completed Blueimp (`ContentRangeHandler`) uploads also include `"files": [{"name": ..., "size": ..., "type": ...}]`.
- `laravelchunkupload.Response(save)` encodes `save.Response()` as HTTP 200 JSON.

## Chunk existence probes (Resumable.js and Flow.js)

Resumable.js and Flow.js can issue `GET` requests before uploading each chunk (`testChunks: true`). Call `laravelchunkupload.HasChunk(r, originalName)` (or `chunkupload.HasChunk` in the core package) and return HTTP 200 when present or HTTP 204 when missing.

## Customizing handler detection

Use `Config.CustomHandlers` to append custom `chunkupload.HandlerRegistration` detectors after the built-in handlers, `Config.OverrideHandlers` to restrict detection to a specific subset (for example Dropzone only), or `Config.FallbackHandler` to replace `SingleHandler`.

```go
laravelchunkupload.New(func(cfg *laravelchunkupload.Config) {
	cfg.OverrideHandlers = []chunkupload.HandlerRegistration{
		chunkupload.DropZoneRegistration(),
	}
})
```
