# Changelog

All notable changes to this package. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow the package standards'
versioning rules: while the version is `0.x`, a minor release may break, a patch never does.

## [Unreleased]

## [0.3.0] - 2026-12-28

Requires `go.laravel.com` v0.7.0 (was v0.4.0).

### Changed

- **Breaking:** requires `go.laravel.com` v0.7.0 (was v0.4.0).

### Migration from 0.2

Before, your application's `go.mod` listed:

```go
require (
    github.com/bowerbird-si/laravel-go-chunk-upload v0.2.0
    go.laravel.com v0.4.0
)
```

Update both dependencies:

```sh
go get go.laravel.com@v0.7.0 github.com/bowerbird-si/laravel-go-chunk-upload@v0.3.0
go mod tidy
```

After, your `go.mod` should list:

```go
require (
    github.com/bowerbird-si/laravel-go-chunk-upload v0.3.0
    go.laravel.com v0.7.0
)
```

No package API changes are needed.

## [0.2.0] - 2026-12-17

Requires `go.laravel.com` v0.4.0 (was v0.3.0).

### Changed

- **Breaking:** requires `go.laravel.com` v0.4.0 (was v0.3.0).

### Migration from 0.1

Before, your application's `go.mod` listed:

```go
require (
    github.com/bowerbird-si/laravel-go-chunk-upload v0.1.0
    go.laravel.com v0.3.0
)
```

Update both dependencies:

```sh
go get go.laravel.com@v0.4.0 github.com/bowerbird-si/laravel-go-chunk-upload@v0.2.0
go mod tidy
```

After, your `go.mod` should list:

```go
require (
    github.com/bowerbird-si/laravel-go-chunk-upload v0.2.0
    go.laravel.com v0.4.0
)
```

No package API changes are needed.

## [0.1.0] - 2026-12-15

### Added

- Framework-free stdlib-only core package (`chunkupload`) porting `pion/laravel-chunk-upload` v1.6.3:
  - Auto-detection (`HandlerFactory`) and handlers for RFC 7233 `Content-Range` (Blueimp), Plupload (`chunk`/`chunks`), Flow.js (`ng-flow`), Resumable.js, Dropzone, simple-uploader (`chunkNumber`/`totalChunks`), ng-file-upload, and `SingleUploadHandler` fallback, plus custom and override handler registration.
  - Sequential and parallel chunk receiving (`FileReceiver`, `HasChunk`), immutable `.state` upload manifests with per-part SHA-256 verification, atomic per-generation merges, persistent completion records, JS library JSON response shapes, and `net/http` multipart extraction (`RequestFromHTTP`) with whole-request byte and part-count budgets.
  - `LocalStore` anchored via step-by-step `(*os.Root).OpenRoot` containment, 256-stripe context-cancellable locks with persistent Unix `flock` stripe files, `ChunkStorage` stale-chunk cleanup (`OldChunkFiles`, `Files`, `Clear`, `DeleteEmptyDirectories`, `ChunkFile.Move`), and PHP-compatible relative clear timestamp parsing.
  - Hardened upload defaults (`Limits`: `MaxChunkSize`, `MaxTotalSize`, `MaxChunks`), concrete protocol isolation, optional authenticated `WithOwnerID`, threat model (`design/threat-model.md`), and five native Go fuzz targets.
- Laravel for Go adapter package (`laravelchunkupload` on `go.laravel.com` v0.3.0):
  - `Package` service provider reading `CHUNK_UPLOAD_*` environment variables with fail-closed startup validation, `Receive`, `NewReceiver`, `HasChunk` / `HasChunkForOwner`, `LimitMiddleware` / `ApplyRequestLimits`, `Response`, `ErrorResponse`, `Store`, and `StoreAs`.
  - Automatic `LocalStore` backing for `config.LocalDisk` (verified symlink-free containment, atomic `rmdir`, and cross-process Unix `flock` locks) and `DiskStore` for remote object disks.
  - `uploads:clear` console command (`ClearChunksCommand`) and configurable scheduler registration.
- Full conformance test suite verified against 79 PHP-generated fixtures (28 covered, 3 deliberate divergences documented in `parity.toml` and `docs/migrating-from-php.md`: SHA-256 hex storage keys, `4/32/28` hex sharding, and typed env/callback configuration instead of `vendor:publish`; plus Go returning `ErrMissingFile` instead of PHP `false` for missing uploads and failing closed with HTTP 416 on present malformed `Content-Range` headers in `Receive()`).
- User documentation site pages (`docs/`) and runnable examples.
