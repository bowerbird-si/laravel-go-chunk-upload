# Getting started

Install `laravel-go-chunk-upload`, register the package in your Laravel for Go application, and receive your first chunked upload in minutes.

## Prerequisites

- Go 1.27 or newer
- A Laravel for Go application using `go.laravel.com` v0.3.0 (optional if you use only the stdlib core package `chunkupload`)

## Install

```sh
go get github.com/bowerbird-si/laravel-go-chunk-upload
```

## Register the package

Add `laravelchunkupload.New()` to `laravel.Options.Packages` and mount a `POST` upload route. The package loads `CHUNK_UPLOAD_*` environment variables, verifies the configured storage disk at startup, registers the `uploads:clear` console command, and adds `uploads:clear` to the application scheduler.

```go
package main

import (
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/storage"
	"go.laravel.com/web"

	"github.com/bowerbird-si/laravel-go-chunk-upload/laravelchunkupload"
)

func appOptions() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			laravelchunkupload.New(func(cfg *laravelchunkupload.Config) {
				cfg.Limits.MaxChunkSize = 10 << 20  // 10 MiB per chunk
				cfg.Limits.MaxTotalSize = 200 << 20 // 200 MiB assembled file
			}),
		},
		Routes: laravel.Routes{
			API: func(route *routing.Router, _ *config.Config) {
				route.Post("/uploads", func(r *web.Request) *web.Response {
					save, err := laravelchunkupload.Receive(r, "file")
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
				})
			},
		},
	}
}
```

Pass the `laravel.Options` value to `laravel.Run` or `laravel.New` in `main`. Make sure your route's `web.Limits.Uploads` allows at least `MaxChunkSize` plus multipart form overhead.

## Using the core package without Laravel

Import the root module `github.com/bowerbird-si/laravel-go-chunk-upload` directly when building a standalone `net/http` service or CLI. It imports only the Go standard library.

```go
cfg := chunkupload.DefaultConfig()
store, err := chunkupload.NewLocalStore("/var/data/uploads", cfg.ChunksDir)
if err != nil {
	return err
}
cs, err := chunkupload.NewChunkStorage(store, cfg)
if err != nil {
	return err
}

req, cleanup, err := chunkupload.RequestFromHTTP(httpReq, "file", cfg.Limits)
if err != nil {
	return err
}
defer cleanup()

receiver, err := chunkupload.NewFileReceiver(req, cs)
if err != nil {
	return err
}
save, err := receiver.Receive(httpReq.Context())
if err != nil {
	return err
}
```

## Next

- Read [Handlers](handlers.md) to see all seven supported JavaScript upload libraries and their detection order.
- Read [Configuration](configuration.md) to tune quotas, disks, and scheduled cleanup.
- Read [Cookbook](cookbook.md) for complete recipes including Resumable.js chunk probes and Blueimp responses.
