# Migrating from PHP

Map classes, configuration keys, commands, and exceptions from `pion/laravel-chunk-upload` v1.6.3 to `laravel-go-chunk-upload` and review deliberate differences.

## Side-by-side controller migration

Before (PHP):

```php
$receiver = new FileReceiver('file', $request, HandlerFactory::classFromRequest($request));
if ($receiver->isUploaded() === false) {
    throw new UploadMissingFileException();
}
$save = $receiver->receive();
if ($save->isFinished()) {
    $file = $save->getFile();
    return response()->json(['status' => true, 'done' => 100]);
}
return response()->json([
    'done' => $save->handler()->getPercentageDone(),
    'status' => true,
]);
```

After (Go with Laravel for Go):

```go
save, err := laravelchunkupload.Receive(r, "file", chunkupload.WithOwnerID(userID))
if err != nil {
	return laravelchunkupload.ErrorResponse(err)
}
if save.IsFinished() {
	disk := storage.From(r).Disk("local")
	path, err := laravelchunkupload.Store(r.Context(), save.File(), disk, "uploads", "bin")
	if err != nil {
		return laravelchunkupload.ErrorResponse(err)
	}
	return web.JSON(map[string]any{"status": true, "done": 100, "path": path})
}
return laravelchunkupload.Response(save)
```

## API and config mapping

| PHP (`pion/laravel-chunk-upload`) | Go (`laravel-go-chunk-upload`) |
| --- | --- |
| `ChunkUploadServiceProvider` | `laravelchunkupload.New(...)` in `laravel.Options.Packages` |
| `FileReceiver` | `chunkupload.NewFileReceiver` / `laravelchunkupload.NewReceiver` / `laravelchunkupload.Receive` |
| `HandlerFactory::classFromRequest($req)` | `factory.Detect(req, name, cfg)` / `factory.DetectKind(req)` |
| `HandlerFactory::register($cls)` | `factory.Register(reg)` / `Config.CustomHandlers` |
| `HandlerFactory::setHandlers($list)` | `factory.SetHandlers(list)` / `Config.OverrideHandlers` |
| `AbstractSave::isFinished()` | `save.IsFinished()` |
| `AbstractSave::getFile()` | `save.File()` (returns `nil` until finished) |
| `AbstractHandler::getPercentageDone()` | `save.PercentageDone()` / `save.Handler().PercentageDone()` |
| `ChunkStorage::files($rejectClosure)` | `cs.Files(ctx, reject)` / `cs.FilesByDirectory(ctx, dir, recursive, reject)` |
| `ChunkStorage::oldChunkFiles()` | `cs.OldChunkFiles(ctx)` |
| `ChunkFile::move($path)` | `chunkFile.Move(ctx, targetRelPath)` |
| `php artisan uploads:clear` | `go run . uploads:clear` (`laravelchunkupload.ClearChunksCommand`) |
| `config('chunk-upload.storage.chunks')` | `CHUNK_UPLOAD_STORAGE_CHUNKS` / `Config.ChunksDir` (`"chunks"`) |
| `config('chunk-upload.storage.disk')` | `CHUNK_UPLOAD_STORAGE_DISK` / `Config.Disk` (`"local"`) |
| `config('chunk-upload.clear.timestamp')` | `CHUNK_UPLOAD_CLEAR_TIMESTAMP` / `Config.ClearTimestamp` (`"-3 HOURS"`) |
| `config('chunk-upload.clear.schedule.enabled')` | `CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED` / `Config.ScheduleEnabled` (`true`) |
| `config('chunk-upload.clear.schedule.cron')` | `CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON` / `Config.ScheduleCron` (`"25 * * * *"`) |
| `config('chunk-upload.chunk.name.use.session')` | `CHUNK_UPLOAD_USE_SESSION` / `Config.UseSessionForName` (`true`) |
| `config('chunk-upload.chunk.name.use.browser')` | `CHUNK_UPLOAD_USE_BROWSER` / `Config.UseBrowserInfoForName` (`false`) |
| `config('chunk-upload.logging.enabled')` | `CHUNK_UPLOAD_LOGGING_ENABLED` / `Config.LoggingEnabled` (`false`) |
| `UploadMissingFileException` | `chunkupload.ErrMissingFile` |
| `UploadFailedException` | `chunkupload.ErrUploadFailed` |
| `ChunkInvalidValueException` | `chunkupload.ErrInvalidChunkParams` |
| `ContentRangeValueToLargeException` | `chunkupload.ErrContentRangeTooLarge` |
| `ChunkSaveException` | `chunkupload.ErrChunkSave` |
| `MissingChunkFilesException` | `chunkupload.ErrMissingChunkFiles` |

## Deliberate differences from PHP

These rows are marked `diverged` in [`parity.toml`](../parity.toml):

1. **`naming.chunk_file_name`:** On-disk storage keys are derived from a lowercase 64-character SHA-256 hex digest of length-prefixed upload scope components (`DeriveStorageKey`, mixing concrete `HandlerKind` and optional `OwnerID`) rather than embedding client identifiers or session strings in filesystem paths. `Handler.ChunkFileName()` still formats the logical PHP-compatible name, and session-to-browser fallback matches PHP.
2. **`storage.directory_sharding`:** Upload directories and merged `.part` files shard the 64-character SHA-256 hex key into `4/32/28` hex segments (`<chunksDir>/<hex[0:4]>/<hex[4:36]>/<hex[36:64]>`). Do not parse client identifiers out of chunk paths on disk.
3. **`provider.publish_config`:** Laravel for Go configures packages via typed `laravelchunkupload.Config`, Go callbacks, and `CHUNK_UPLOAD_*` environment variables instead of `vendor:publish` PHP config files.

## Migration notes

- **Missing-file return value:** In PHP, `FileReceiver::receive()` returns `false` when no file is present; in Go, `FileReceiver.IsUploaded()` returns `false` and `FileReceiver.Receive()` returns `chunkupload.ErrMissingFile` (idiomatic Go error handling).
- **Explicit quotas are active by default:** `MaxChunkSize` defaults to 10 MiB, `MaxTotalSize` to 500 MiB, and `MaxChunks` to 1000. Raise them via `CHUNK_UPLOAD_MAX_*` or `Config.Limits` if your application accepts larger files, and attach `laravelchunkupload.LimitMiddleware()` on upload routes.
- **Strict `Content-Range` checks:** While `HandlerFactory.DetectKind` preserves PHP's `SingleUploadHandler` fallback on malformed `Content-Range` syntax, `FileReceiver.Receive()` fails closed with `ErrInvalidContentRange` (HTTP 416) whenever a present `Content-Range` header is malformed or duplicated, as well as on overlapping, gapped, inverted, out-of-range, and payload-length-mismatched requests.
- **Immutable upload manifests and completion records:** Mid-upload changes to `TotalChunks` or declared total size and replays of already-completed uploads are rejected (`ErrAlreadyMerged` survives `Store`/`Remove` until `uploads:clear` expires the `.state` manifest).
- **Content-Range percentage on small files:** Matching PHP's `ceil($bytesEnd / $bytesTotal * 100)`, `PercentageDone()` for a final chunk on files smaller than 100 bytes can be less than 100 (for example `94` on a 15-byte file). Always check `save.IsFinished()`, not `save.PercentageDone() == 100`.
- **Clean up merged files:** Call `laravelchunkupload.Store(...)` or `save.File().Remove(ctx)` after moving the assembled upload so completed `.part` files do not wait for `uploads:clear`.
