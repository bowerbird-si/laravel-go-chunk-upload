# Cookbook

End-to-end upload route recipes for Dropzone parallel uploads, Resumable.js resumable probes, Blueimp `Content-Range` uploads, and standalone `net/http` services.

## 1. Parallel Dropzone upload stored on a Laravel disk

**Goal:** Accept parallel chunked uploads from Dropzone.js, move the completed file to a destination directory using a random filename, and delete the temporary chunk file.

**Setup:** Register `laravelchunkupload.New()` in `laravel.Options.Packages` and ensure `web.Limits.Uploads` on the route is larger than `CHUNK_UPLOAD_MAX_CHUNK_SIZE`.

```go
route.Post("/uploads/dropzone", func(r *web.Request) *web.Response {
	save, err := laravelchunkupload.Receive(r, "file")
	if err != nil {
		return laravelchunkupload.ErrorResponse(err)
	}
	if !save.IsFinished() {
		return laravelchunkupload.Response(save)
	}

	disk := storage.From(r).Disk("local")
	storedPath, err := laravelchunkupload.Store(r.Context(), save.File(), disk, "completed", "bin")
	if err != nil {
		return laravelchunkupload.ErrorResponse(err)
	}
	return web.JSON(map[string]any{
		"status": true,
		"done":   save.PercentageDone(),
		"path":   storedPath,
	})
})
```

**How it works and pitfalls:** Dropzone sets `RequiresFinalChunkOnLastChunk() == false`, so whichever concurrent chunk reaches 100% acquires the per-upload lock, merges all parts `1..N` atomically, and receives `save.IsFinished() == true`. `laravelchunkupload.Store` generates a 40-character random filename and removes the merged `.part` file after copying; never pass `save.File().ClientOriginalName()` as a destination filename.

## 2. Resumable.js or Flow.js with `testChunks` GET probe

**Goal:** Allow clients to resume interrupted uploads without re-sending chunks that already arrived on the server.

**Setup:** Mount both `GET` and `POST` handlers on the same upload URL.

```go
route.Get("/uploads/resumable", func(r *web.Request) *web.Response {
	filename := r.URL.Query().Get("resumableFilename")
	if filename == "" {
		filename = r.URL.Query().Get("flowFilename")
	}
	exists, err := laravelchunkupload.HasChunk(r, filename)
	if err != nil {
		return laravelchunkupload.ErrorResponse(err)
	}
	if !exists {
		return web.NoContent()
	}
	return web.JSON(map[string]any{"status": true})
})

route.Post("/uploads/resumable", func(r *web.Request) *web.Response {
	save, err := laravelchunkupload.Receive(r, "file")
	if err != nil {
		return laravelchunkupload.ErrorResponse(err)
	}
	if !save.IsFinished() {
		return laravelchunkupload.Response(save)
	}

	disk := storage.From(r).Disk("local")
	storedPath, err := laravelchunkupload.Store(r.Context(), save.File(), disk, "resumable", "bin")
	if err != nil {
		return laravelchunkupload.ErrorResponse(err)
	}
	return web.JSON(map[string]any{
		"status": true,
		"done":   100,
		"path":   storedPath,
	})
})
```

**How it works and pitfalls:** `HasChunk` hashes the exact same handler ID, filename, session/browser scope, and identifier as `Receive`, so both `GET` and `POST` must run behind the same session middleware (or both without sessions). Return HTTP 204 when the chunk is absent so Resumable.js uploads it, and HTTP 200 when present so Resumable.js skips it.

## 3. Blueimp / jQuery-File-Upload (`Content-Range`) response

**Goal:** Accept sequential RFC 7233 `Content-Range` uploads and return the `files` array Blueimp expects on completion.

**Setup:** Mount a `POST` route; `HandlerFactory` checks `Content-Range` first by default.

```go
route.Post("/uploads/blueimp", func(r *web.Request) *web.Response {
	save, err := laravelchunkupload.Receive(r, "file")
	if err != nil {
		return laravelchunkupload.ErrorResponse(err)
	}
	if save.IsFinished() {
		disk := storage.From(r).Disk("local")
		if _, err := laravelchunkupload.Store(r.Context(), save.File(), disk, "blueimp", "bin"); err != nil {
			return laravelchunkupload.ErrorResponse(err)
		}
		return laravelchunkupload.Response(save)
	}
	return laravelchunkupload.Response(save)
})
```

**How it works and pitfalls:** When `save.IsFinished()` is true for `ContentRangeHandler`, `save.Response()` populates `files` with sanitized client name, final byte size, and MIME type. Overlapping, gapped, out-of-range, or length-mismatched `Content-Range` headers are rejected with HTTP 416 via `ErrorResponse`.

## 4. Framework-free `net/http` upload handler

**Goal:** Receive chunked uploads in a standard library Go HTTP server without importing `go.laravel.com`.

**Setup:** Create a `chunkupload.LocalStore` and `chunkupload.ChunkStorage` once at startup and pass them to your handler.

```go
func newUploadHandler(cs *chunkupload.ChunkStorage) http.HandlerFunc {
	cfg := cs.Config()
	return func(w http.ResponseWriter, r *http.Request) {
		req, cleanup, err := chunkupload.RequestFromHTTP(r, "file", cfg.Limits)
		if err != nil {
			http.Error(w, "invalid upload", chunkupload.HTTPStatus(err))
			return
		}
		defer cleanup()

		recv, err := chunkupload.NewFileReceiver(req, cs)
		if err != nil {
			http.Error(w, "upload failed", chunkupload.HTTPStatus(err))
			return
		}
		save, err := recv.Receive(r.Context())
		if err != nil {
			http.Error(w, "chunk rejected", chunkupload.HTTPStatus(err))
			return
		}
		if save.IsFinished() {
			defer save.File().Remove(r.Context())
			// Stream save.File().Open(r.Context()) to your destination here.
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(save.Response())
	}
}
```

**How it works and pitfalls:** Always call `defer cleanup()` after `RequestFromHTTP` to remove the temporary multipart spool file, and call `save.File().Remove(ctx)` once the assembled file has been copied to permanent storage.
