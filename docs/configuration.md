# Configuration

Configure storage disks, chunk directories, security quotas, naming scope, debug logging, and scheduled stale-chunk cleanup through `CHUNK_UPLOAD_*` environment variables or Go callbacks.

## Environment variables and defaults

`laravelchunkupload.New()` reads these variables from `app.Env()` before running any Go configure callbacks. Invalid values fail application startup closed.

| Environment variable | `laravelchunkupload.Config` field | Default | Description |
| --- | --- | --- | --- |
| `CHUNK_UPLOAD_STORAGE_DISK` | `Disk` | `local` | Named disk in `config.Filesystems.Disks` |
| `CHUNK_UPLOAD_STORAGE_CHUNKS` | `ChunksDir` | `chunks` | Relative directory inside `Disk` holding chunks |
| `CHUNK_UPLOAD_CLEAR_TIMESTAMP` | `ClearTimestamp` | `-3 HOURS` | Relative age expression for `uploads:clear` |
| `CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED` | `ScheduleEnabled` | `true` | Schedule `uploads:clear` automatically |
| `CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON` | `ScheduleCron` | `25 * * * *` | Five-field cron schedule for `uploads:clear` |
| `CHUNK_UPLOAD_USE_SESSION` | `UseSessionForName` | `true` | Scope chunk keys by active session ID (falls back to browser info when `true` and no session is attached) |
| `CHUNK_UPLOAD_USE_BROWSER` | `UseBrowserInfoForName` | `false` | Scope chunk keys by client IP and `User-Agent` |
| `CHUNK_UPLOAD_LOGGING_ENABLED` | `LoggingEnabled` | `false` | Emit structured `slog` events for parallel chunks and merges |
| `CHUNK_UPLOAD_PARALLEL_POLL_TIMEOUT` | `ParallelPollTimeout` | `500ms` | Wait budget on final chunk for sibling parallel chunks |
| `CHUNK_UPLOAD_PARALLEL_POLL_INTERVAL` | `ParallelPollInterval` | `100ms` | Poll interval during `ParallelPollTimeout` |
| `CHUNK_UPLOAD_MAX_CHUNK_SIZE` | `Limits.MaxChunkSize` | `10485760` (10 MiB) | Maximum bytes accepted per single chunk |
| `CHUNK_UPLOAD_MAX_TOTAL_SIZE` | `Limits.MaxTotalSize` | `524288000` (500 MiB) | Maximum assembled bytes per upload |
| `CHUNK_UPLOAD_MAX_CHUNKS` | `Limits.MaxChunks` | `1000` | Maximum chunks allowed per upload (`1..100000`) |

> **Client scope note:** Browser fallback activates when `UseSessionForName` is `true` and no session ID is present (matching PHP). Setting `UseSessionForName = false` while leaving `UseBrowserInfoForName = false` disables both client scopes. On authenticated or sessionless routes, pass `chunkupload.WithOwnerID(userID)` (and `laravelchunkupload.HasChunkForOwner` for GET probes) to bind uploads to the authenticated owner.

## Clear timestamp format

`ClearTimestamp` accepts PHP-style relative offsets matching PHP's `strtotime` sign grammar — each term carries its own sign, with unsigned terms positive (`"-1 day 2 hours"` evaluates to `-22h`, while `"-1 day -2 hours"` evaluates to `-26h`) — as well as negative Go durations (`"-3h"`, `"-45m"`). Startup validation rejects expressions that resolve in the future so a misconfiguration cannot erase active uploads. You can also set `Config.ClearMaxAge` directly in Go.

## Cleaning stale chunks (`uploads:clear`)

Registering `laravelchunkupload.New()` registers the `uploads:clear` console command and, when `ScheduleEnabled` is `true`, schedules it on `ScheduleCron` (`25 * * * *` by default).

Run it manually with:

```sh
go run . uploads:clear
```

The command scans strictly inside `ChunksDir`, locks each recognized upload key and re-checks modification time before deleting `.part` files older than the configured cutoff, expires old `.state` manifests inside recognized upload directories, and prunes empty upload directories on local disks. Non-`.part` files and unrelated directories remain untouched.

## Configuring via Go callbacks

```go
laravelchunkupload.New(func(cfg *laravelchunkupload.Config) {
	cfg.Disk = "local"
	cfg.ChunksDir = "uploads/chunks"
	cfg.ClearTimestamp = "-2 hours"
	cfg.ScheduleCron = "15 * * * *"
	cfg.Limits.MaxChunkSize = 5 << 20
	cfg.Limits.MaxTotalSize = 100 << 20
	cfg.Limits.MaxChunks = 200
})
```
