package laravelchunkupload_test

import (
	"fmt"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/storage"
	"go.laravel.com/web"

	"github.com/bowerbird-si/laravel-go-chunk-upload/laravelchunkupload"
)

func ExampleNew() {
	opts := laravel.Options{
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
	fmt.Printf("configured packages: %d\n", len(opts.Packages))
	// Output:
	// configured packages: 1
}
