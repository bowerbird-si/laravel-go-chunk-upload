# laravel-go-chunk-upload

Go port of [`pion/laravel-chunk-upload`](https://github.com/pionl/laravel-chunk-upload): resumable chunked file uploads for multiple JavaScript upload libraries in Laravel for Go.

It detects and assembles chunked uploads from RFC 7233 `Content-Range` (Blueimp / jQuery-File-Upload), Plupload, Flow.js, Resumable.js, Dropzone.js, simple-uploader, and ng-file-upload, with a single-file fallback. The root `chunkupload` package uses only the Go standard library; `laravelchunkupload` integrates with `go.laravel.com` storage disks, request binding, the `uploads:clear` command, and the task scheduler.

| If you want to… | Read |
| --- | --- |
| Install the module and handle your first chunked upload | [Getting started](getting-started.md) |
| Understand handler auto-detection, JS library formats, and save responses | [Handlers](handlers.md) |
| Configure storage disks, quotas, clear timestamps, and scheduled cleanup | [Configuration](configuration.md) |
| Copy complete upload route and `net/http` recipes | [Cookbook](cookbook.md) |
| Map PHP classes, config keys, and exceptions to Go | [Migrating from PHP](migrating-from-php.md) |
| Diagnose HTTP status codes, sentinel errors, and startup failures | [Troubleshooting](troubleshooting.md) |
| Review trust boundaries, path isolation, quotas, and cleanup safety | [Security](security.md) |

See the [README](../README.md#differences-from-php) for a summary of deliberate differences from the PHP package.

Community package, not affiliated with Laravel.
