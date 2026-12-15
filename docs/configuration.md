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
| `CHUNK_UPLOAD_USE_SESSION` | `UseSessionForName` | `true` | Scope chunk keys by active session ID (falls back to browser info when no session is attached) |
| `CHUNK_UPLOAD_USE_BROWSER` | `UseBrowserInfoForName` | `false` | Scope chunk keys by client IP and `User-Agent` |
| `CHUNK_UPLOAD_LOGGING_ENABLED` | `LoggingEnabled` | `false` | Emit structured `slog` events for parallel chunks and merges |
| `CHUNK_UPLOAD_PARALLEL_POLL_TIMEOUT` | `ParallelPollTimeout` | `500ms` | Wait budget on final chunk for sibling parallel chunks |
| `CHUNK_UPLOAD_PARALLEL_POLL_INTERVAL` | `ParallelPollInterval` | `100ms` | Poll interval during `ParallelPollTimeout` |
| `CHUNK_UPLOAD_MAX_CHUNK_SIZE` | `Limits.MaxChunkSize` | `10485760` (10 MiB) | Maximum bytes accepted per single chunk |
| `CHUNK_UPLOAD_MAX_TOTAL_SIZE` | `Limits.MaxTotalSize` | `524288000` (500 MiB) | Maximum assembled bytes per upload |
| `CHUNK_UPLOAD_MAX_CHUNKS` | `Limits.MaxChunks` | `1000` | Maximum chunks allowed per upload (`1..100000`) |

## Clear timestamp format

`ClearTimestamp` accepts PHP-style relative negative offsets (for example `"-3 HOURS"`, `"-30 minutes"`, `"-1 day 2 hours"`, `"-2 weeks"`) as well as negative Go durations (for example `"-3h"`, `"-45m"`). Startup validation rejects future timestamps so a misconfiguration cannot erase active uploads. You can also set `Config.ClearMaxAge` directly in Go.

## Cleaning stale chunks (`uploads:clear`)

Registering `laravelchunkupload.New()` registers the `uploads:clear` console command and, when `ScheduleEnabled` is `true`, schedules it on `ScheduleCron` (`25 * * * *` by default).

Run it manually with:

```sh
go run . uploads:clear
```

The command scans strictly inside `ChunksDir`, deletes only `.part` files whose modification time is older than the configured cutoff, and removes empty upload directories left behind by deleted `.part` files. Non-`.part` files and unrelated directories remain untouched.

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
