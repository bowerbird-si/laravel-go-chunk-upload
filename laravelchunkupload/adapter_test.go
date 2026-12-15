package laravelchunkupload_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/routing"
	"go.laravel.com/storage"
	"go.laravel.com/web"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
	"github.com/bowerbird-si/laravel-go-chunk-upload/laravelchunkupload"
)

func newTestApp(t *testing.T, envMap map[string]string, pkgOpts ...func(*laravelchunkupload.Config)) (*laravel.App, string) {
	t.Helper()
	root := t.TempDir()
	localRoot := filepath.Join(root, "storage", "app")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("mkdir storage/app: %v", err)
	}

	if envMap == nil {
		envMap = map[string]string{}
	}
	envCopy := make(map[string]string, len(envMap)+3)
	envCopy["APP_ENV"] = "testing"
	envCopy["APP_KEY"] = "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	for k, v := range envMap {
		envCopy[k] = v
	}

	opts := laravel.Options{
		Env: config.NewEnv(envCopy),
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.App.BasePath = root
			cfg.App.Env = config.Testing
			cfg.Filesystems.Default = "local"
			cfg.Filesystems.Disks = map[string]config.Disk{
				"local": config.LocalDisk{Root: localRoot},
			}
		},
		Packages: []laravel.Package{
			laravelchunkupload.New(pkgOpts...),
		},
		Routes: laravel.Routes{
			API: func(route *routing.Router, _ *config.Config) {
				route.Post("/upload", func(r *web.Request) *web.Response {
					save, err := laravelchunkupload.Receive(r, "file")
					if err != nil {
						return laravelchunkupload.ErrorResponse(err)
					}
					if save.IsFinished() {
						disk := storage.From(r).Disk("local")
						stored, storeErr := laravelchunkupload.Store(r.Context(), save.File(), disk, "completed", "txt")
						if storeErr != nil {
							return laravelchunkupload.ErrorResponse(storeErr)
						}
						resp := save.Response()
						return web.JSON(map[string]any{
							"status": resp.Status,
							"done":   resp.Done,
							"stored": stored,
							"files":  resp.Files,
						})
					}
					return laravelchunkupload.Response(save)
				})
				route.Get("/upload", func(r *web.Request) *web.Response {
					exists, err := laravelchunkupload.HasChunk(r, r.URL.Query().Get("resumableFilename"))
					if err != nil {
						return laravelchunkupload.ErrorResponse(err)
					}
					if !exists {
						return web.NoContent()
					}
					return web.JSON(map[string]any{"status": true})
				})
			},
		},
	}

	app, err := laravel.New(opts)
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	t.Cleanup(func() { _ = app.Close() })
	return app, localRoot
}

func makeMultipartReq(t *testing.T, target string, fields map[string]string, headers map[string]string, fileField, filename string, data []byte) *http.Request {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			t.Fatalf("WriteField %s: %v", k, err)
		}
	}
	if fileField != "" {
		fw, err := mw.CreateFormFile(fileField, filename)
		if err != nil {
			t.Fatalf("CreateFormFile: %v", err)
		}
		if _, err := fw.Write(data); err != nil {
			t.Fatalf("write file: %v", err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Close multipart: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, target, &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return req
}

func TestLaravelAdapterEndToEndDropzoneAndStore(t *testing.T) {
	t.Parallel()
	app, localRoot := newTestApp(t, nil)

	parts := [][]byte{[]byte("first-half|"), []byte("second-half")}
	var storedPath string
	for i, part := range parts {
		req := makeMultipartReq(t, "/api/upload", map[string]string{
			"dzuuid":            "adapter-dz-001",
			"dzchunkindex":      fmt.Sprintf("%d", i),
			"dztotalchunkcount": "2",
		}, nil, "file", "notes.txt", part)

		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("chunk %d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
		var payload map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if i == 0 {
			if payload["done"] != float64(50) || payload["status"] != true {
				t.Fatalf("unexpected chunk 0 payload: %v", payload)
			}
		} else {
			if payload["done"] != float64(100) || payload["status"] != true {
				t.Fatalf("unexpected chunk 1 payload: %v", payload)
			}
			storedPath, _ = payload["stored"].(string)
		}
	}

	if !strings.HasPrefix(storedPath, "completed/") || !strings.HasSuffix(storedPath, ".txt") {
		t.Fatalf("unexpected storedPath: %q", storedPath)
	}
	got, err := os.ReadFile(filepath.Join(localRoot, filepath.FromSlash(storedPath)))
	if err != nil {
		t.Fatalf("read stored file: %v", err)
	}
	if string(got) != "first-half|second-half" {
		t.Fatalf("assembled file = %q, want %q", string(got), "first-half|second-half")
	}
}

func TestLaravelAdapterContentRangeAndResumableProbe(t *testing.T) {
	t.Parallel()
	app, localRoot := newTestApp(t, nil)

	// 1. Content-Range end-to-end
	crReq1 := makeMultipartReq(t, "/api/upload", nil, map[string]string{
		"Content-Range": "bytes 0-4/10",
	}, "file", "cr.txt", []byte("hello"))
	rec1 := httptest.NewRecorder()
	app.ServeHTTP(rec1, crReq1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("cr1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}

	// Overlapping range rejected with 416 and safe message
	crBad := makeMultipartReq(t, "/api/upload", nil, map[string]string{
		"Content-Range": "bytes 2-6/10",
	}, "file", "cr.txt", []byte("xxxxx"))
	recBad := httptest.NewRecorder()
	app.ServeHTTP(recBad, crBad)
	if recBad.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("overlap status=%d, want 416 (body=%s)", recBad.Code, recBad.Body.String())
	}
	if strings.Contains(recBad.Body.String(), localRoot) {
		t.Fatalf("error response leaked local filesystem path: %s", recBad.Body.String())
	}

	// 2. Resumable.js chunk + GET probe
	rjsReq := makeMultipartReq(t, "/api/upload?resumableChunkNumber=1&resumableTotalChunks=2&resumableIdentifier=rjs-probe-1&resumableFilename=probe.txt",
		nil, nil, "file", "probe.txt", []byte("part-one"))
	recRjs := httptest.NewRecorder()
	app.ServeHTTP(recRjs, rjsReq)
	if recRjs.Code != http.StatusOK {
		t.Fatalf("rjs1 status=%d body=%s", recRjs.Code, recRjs.Body.String())
	}

	probeFound := httptest.NewRequest(http.MethodGet, "/api/upload?resumableChunkNumber=1&resumableTotalChunks=2&resumableIdentifier=rjs-probe-1&resumableFilename=probe.txt", nil)
	recFound := httptest.NewRecorder()
	app.ServeHTTP(recFound, probeFound)
	if recFound.Code != http.StatusOK {
		t.Fatalf("probe chunk 1 status=%d, want 200", recFound.Code)
	}

	probeMissing := httptest.NewRequest(http.MethodGet, "/api/upload?resumableChunkNumber=2&resumableTotalChunks=2&resumableIdentifier=rjs-probe-1&resumableFilename=probe.txt", nil)
	recMissing := httptest.NewRecorder()
	app.ServeHTTP(recMissing, probeMissing)
	if recMissing.Code != http.StatusNoContent {
		t.Fatalf("probe chunk 2 status=%d, want 204", recMissing.Code)
	}
}

func TestClearChunksCommandAndSchedulerRegistration(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-4 * time.Hour)
	freshTime := now.Add(-15 * time.Minute)

	app, localRoot := newTestApp(t, nil, func(cfg *laravelchunkupload.Config) {
		cfg.Now = func() time.Time { return now }
	})

	// 1. Verify uploads:clear is registered on schedule:list with default cron "25 * * * *".
	var schedOut bytes.Buffer
	if err := app.Call(context.Background(), console.New(nil, &schedOut, &schedOut), "schedule:list"); err != nil {
		t.Fatalf("schedule:list: %v\n%s", err, schedOut.String())
	}
	if !strings.Contains(schedOut.String(), "uploads:clear") || !strings.Contains(schedOut.String(), "25 * * * *") {
		t.Fatalf("expected uploads:clear with '25 * * * *' in schedule:list, got:\n%s", schedOut.String())
	}

	// 2. When no old files exist, prints "Chunks: no old files".
	var emptyOut bytes.Buffer
	if err := app.Call(context.Background(), console.New(nil, &emptyOut, &emptyOut), "uploads:clear"); err != nil {
		t.Fatalf("uploads:clear empty: %v", err)
	}
	if !strings.Contains(emptyOut.String(), "Chunks: no old files") {
		t.Fatalf("expected 'Chunks: no old files', got:\n%s", emptyOut.String())
	}

	// 3. Populate stale and fresh chunks + non-.part files, run uploads:clear.
	writeAged := func(rel string, mod time.Time) {
		t.Helper()
		full := filepath.Join(localRoot, "chunks", filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(full, []byte("payload"), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := os.Chtimes(full, mod, mod); err != nil {
			t.Fatalf("chtimes: %v", err)
		}
	}
	writeAged("dead/u1/expired.part", oldTime)
	writeAged("stal/u2/expired.part", oldTime)
	writeAged("stal/u2/keep.txt", oldTime)
	writeAged("fres/u3/recent.part", freshTime)

	// Also place a stale .part file OUTSIDE chunks/ to verify it is never touched.
	outside := filepath.Join(localRoot, "other", "outside.part")
	_ = os.MkdirAll(filepath.Dir(outside), 0o755)
	_ = os.WriteFile(outside, []byte("keep-outside"), 0o600)
	_ = os.Chtimes(outside, oldTime, oldTime)

	var clearOut bytes.Buffer
	if err := app.Call(context.Background(), console.New(nil, &clearOut, &clearOut), "uploads:clear"); err != nil {
		t.Fatalf("uploads:clear: %v\n%s", err, clearOut.String())
	}
	if !strings.Contains(clearOut.String(), "Chunks: cleared 2 files") {
		t.Fatalf("expected 'Chunks: cleared 2 files', got:\n%s", clearOut.String())
	}
	if _, err := os.Stat(filepath.Join(localRoot, "chunks", "dead")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dead/ should be pruned, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "chunks", "stal", "u2", "keep.txt")); err != nil {
		t.Fatalf("keep.txt should remain: %v", err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "chunks", "fres", "u3", "recent.part")); err != nil {
		t.Fatalf("recent.part should remain: %v", err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside.part outside chunks/ was deleted: %v", err)
	}
}

func TestConfigEnvParsingAndFailClosedStartup(t *testing.T) {
	t.Parallel()

	// Valid env overrides apply cleanly.
	app, _ := newTestApp(t, map[string]string{
		"CHUNK_UPLOAD_STORAGE_CHUNKS":         "custom-chunks",
		"CHUNK_UPLOAD_CLEAR_TIMESTAMP":        "-1 hour",
		"CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED": "false",
		"CHUNK_UPLOAD_USE_SESSION":            "false",
		"CHUNK_UPLOAD_USE_BROWSER":            "true",
		"CHUNK_UPLOAD_LOGGING_ENABLED":        "true",
		"CHUNK_UPLOAD_MAX_CHUNK_SIZE":         "2097152",
		"CHUNK_UPLOAD_MAX_TOTAL_SIZE":         "10485760",
		"CHUNK_UPLOAD_MAX_CHUNKS":             "50",
	})
	cfg := laravelchunkupload.ConfigFrom(app.Context(context.Background()))
	if cfg.ChunksDir != "custom-chunks" || cfg.ClearTimestamp != "-1 hour" ||
		cfg.ScheduleEnabled || cfg.UseSessionForName || !cfg.UseBrowserInfoForName ||
		!cfg.LoggingEnabled || cfg.Limits.MaxChunkSize != 2097152 ||
		cfg.Limits.MaxTotalSize != 10485760 || cfg.Limits.MaxChunks != 50 {
		t.Fatalf("unexpected env-loaded config: %+v", cfg)
	}

	// Schedule disabled omits uploads:clear from schedule:list.
	var schedOut bytes.Buffer
	if err := app.Call(context.Background(), console.New(nil, &schedOut, &schedOut), "schedule:list"); err != nil {
		t.Fatalf("schedule:list: %v", err)
	}
	if strings.Contains(schedOut.String(), "uploads:clear") {
		t.Fatalf("uploads:clear should not be scheduled when disabled:\n%s", schedOut.String())
	}

	// Unknown disk fails closed at startup.
	root := t.TempDir()
	_, err := laravel.New(laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV":                   "testing",
			"APP_KEY":                   "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
			"CHUNK_UPLOAD_STORAGE_DISK": "nonexistent",
		}),
		Configure: func(c *config.Config, _ *config.Env) {
			c.App.BasePath = root
			c.Filesystems.Default = "local"
			c.Filesystems.Disks = map[string]config.Disk{
				"local": config.LocalDisk{Root: root},
			}
		},
		Packages: []laravel.Package{laravelchunkupload.New()},
	})
	if err == nil {
		t.Fatal("expected laravel.New to fail on unknown disk")
	}

	// Escaping ChunksDir fails closed at startup.
	_, err = laravel.New(laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV":                     "testing",
			"APP_KEY":                     "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
			"CHUNK_UPLOAD_STORAGE_CHUNKS": "../escape",
		}),
		Configure: func(c *config.Config, _ *config.Env) {
			c.App.BasePath = root
			c.Filesystems.Default = "local"
			c.Filesystems.Disks = map[string]config.Disk{
				"local": config.LocalDisk{Root: root},
			}
		},
		Packages: []laravel.Package{laravelchunkupload.New()},
	})
	if err == nil {
		t.Fatal("expected laravel.New to fail on escaping CHUNK_UPLOAD_STORAGE_CHUNKS")
	}
	_ = io.EOF
}

func TestHandlerRegistrationCustomAndOverride(t *testing.T) {
	t.Parallel()

	// Override restricts handlers to Dropzone only.
	appOverride, _ := newTestApp(t, nil, func(cfg *laravelchunkupload.Config) {
		cfg.OverrideHandlers = []chunkupload.HandlerRegistration{
			chunkupload.DropZoneRegistration(),
		}
	})
	overrideKinds := laravelchunkupload.FactoryFrom(appOverride.Context(context.Background())).Handlers()
	if len(overrideKinds) != 1 || overrideKinds[0] != chunkupload.HandlerDropZone {
		t.Fatalf("override handlers = %v, want [dropzone]", overrideKinds)
	}

	// Custom appends to the 7 defaults.
	appCustom, _ := newTestApp(t, nil, func(cfg *laravelchunkupload.Config) {
		cfg.CustomHandlers = []chunkupload.HandlerRegistration{
			chunkupload.SingleRegistration(),
		}
	})
	customKinds := laravelchunkupload.FactoryFrom(appCustom.Context(context.Background())).Handlers()
	if len(customKinds) != 8 || customKinds[7] != chunkupload.HandlerSingle {
		t.Fatalf("custom handlers len=%d last=%v, want 8 and single", len(customKinds), customKinds)
	}
}
