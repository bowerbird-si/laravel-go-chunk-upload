package laravelchunkupload_test

import (
	"bytes"
	"context"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/routing"
	"go.laravel.com/storage"
	"go.laravel.com/web"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
	"github.com/bowerbird-si/laravel-go-chunk-upload/laravelchunkupload"
)

func TestAdapterRejectsSymlinkedChunksDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink test requires Unix")
	}
	t.Parallel()

	app, localRoot := newTestApp(t, nil)
	sibling := filepath.Join(filepath.Dir(localRoot), "outside-sibling")
	if err := os.MkdirAll(sibling, 0o700); err != nil {
		t.Fatalf("mkdir sibling: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sibling, "keep.part"), []byte("secret"), 0o600); err != nil {
		t.Fatalf("write keep.part: %v", err)
	}
	if err := os.Symlink(sibling, filepath.Join(localRoot, "chunks")); err != nil {
		t.Fatalf("symlink chunks: %v", err)
	}

	var out bytes.Buffer
	err := app.Call(context.Background(), console.New(nil, &out, &out), "uploads:clear")
	if !errors.Is(err, chunkupload.ErrInvalidPath) {
		t.Fatalf("uploads:clear on symlinked chunks err = %v, want ErrInvalidPath", err)
	}
	if _, statErr := os.Stat(filepath.Join(sibling, "keep.part")); statErr != nil {
		t.Fatalf("sibling file was unexpectedly removed: %v", statErr)
	}
}

func TestAdapterRejectsDuplicateContentRangeHeader(t *testing.T) {
	t.Parallel()
	app, _ := newTestApp(t, nil)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	p, _ := w.CreateFormFile("file", "dup.bin")
	_, _ = p.Write([]byte("12345"))
	_ = w.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/upload", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	req.Header.Add("Content-Range", "bytes 0-4/10")
	req.Header.Add("Content-Range", "bytes 5-9/10")

	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("duplicate Content-Range status = %d, want 416; body=%s", rec.Code, rec.Body.String())
	}
}

func TestAdapterLimitMiddlewareRejectsOversizedUploadBeforeStaging(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	localRoot := filepath.Join(root, "storage", "app")
	_ = os.MkdirAll(localRoot, 0o755)

	app, err := laravel.New(laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing",
			"APP_KEY": "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		}),
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.App.BasePath = root
			cfg.App.Env = config.Testing
			cfg.Filesystems.Default = "local"
			cfg.Filesystems.Disks = map[string]config.Disk{
				"local": config.LocalDisk{Root: localRoot},
			}
		},
		Packages: []laravel.Package{
			laravelchunkupload.New(func(cfg *laravelchunkupload.Config) {
				cfg.Limits.MaxChunkSize = 512
				cfg.Limits.MaxTotalSize = 1024
			}),
		},
		Routes: laravel.Routes{
			API: func(route *routing.Router, _ *config.Config) {
				route.Post("/upload", func(r *web.Request) *web.Response {
					save, recvErr := laravelchunkupload.Receive(r, "file")
					if recvErr != nil {
						return laravelchunkupload.ErrorResponse(recvErr)
					}
					return laravelchunkupload.Response(save)
				}).Middleware(laravelchunkupload.LimitMiddleware())
			},
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}

	// Send > 1 MiB + 512 bytes so Laravel's tightened Uploads limit triggers 413.
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	p, _ := w.CreateFormFile("file", "big.bin")
	_, _ = p.Write(bytes.Repeat([]byte("X"), (1<<20)+2048))
	_ = w.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/upload", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized upload status = %d, want 413; body=%s", rec.Code, rec.Body.String())
	}
}

func TestAdapterStoreAsValidatesRawDestinationInputs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	localRoot := t.TempDir()
	disk, err := storage.New(config.Filesystems{
		Default: "local",
		Disks:   map[string]config.Disk{"local": config.LocalDisk{Root: localRoot}},
	}, localRoot, nil)
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}

	// Build a minimal verified SavedFile via core single upload.
	store, _ := chunkupload.NewLocalStore(t.TempDir(), "chunks")
	cs, _ := chunkupload.NewChunkStorage(store, chunkupload.DefaultConfig())
	recv, _ := chunkupload.NewFileReceiver(&chunkupload.Request{
		File: chunkupload.NewBytesChunk("ok.txt", "text/plain", []byte("hello")),
	}, cs)
	save, err := recv.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	defer func() { _ = save.File().Remove(ctx) }()

	badCases := []struct {
		dir  string
		name string
	}{
		{dir: "/abs/dir", name: "ok.txt"},
		{dir: "trailing/", name: "ok.txt"},
		{dir: "a//b", name: "ok.txt"},
		{dir: "../escape", name: "ok.txt"},
		{dir: "valid", name: "trailing/"},
		{dir: "valid", name: "/leading"},
		{dir: "valid", name: "sub/file.txt"},
		{dir: "valid", name: ".."},
		{dir: "valid", name: ""},
	}
	for _, tc := range badCases {
		if _, err := laravelchunkupload.StoreAs(ctx, save.File(), disk, tc.dir, tc.name, false); !errors.Is(err, chunkupload.ErrInvalidPath) {
			t.Errorf("StoreAs(dir=%q, name=%q) err = %v, want ErrInvalidPath", tc.dir, tc.name, err)
		}
	}

	dest, err := laravelchunkupload.StoreAs(ctx, save.File(), disk, "completed/2026", "safe.txt", false)
	if err != nil || dest != "completed/2026/safe.txt" {
		t.Fatalf("valid StoreAs = (%q, %v)", dest, err)
	}
}

func TestAdapterOwnerIDAndHasChunkForOwner(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	localRoot := filepath.Join(root, "storage", "app")
	_ = os.MkdirAll(localRoot, 0o755)

	app, err := laravel.New(laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing",
			"APP_KEY": "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		}),
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.App.BasePath = root
			cfg.App.Env = config.Testing
			cfg.Filesystems.Default = "local"
			cfg.Filesystems.Disks = map[string]config.Disk{
				"local": config.LocalDisk{Root: localRoot},
			}
		},
		Packages: []laravel.Package{laravelchunkupload.New()},
		Routes: laravel.Routes{
			API: func(route *routing.Router, _ *config.Config) {
				route.Post("/upload", func(r *web.Request) *web.Response {
					owner := r.Header.Get("X-Owner-ID")
					save, recvErr := laravelchunkupload.Receive(r, "file", chunkupload.WithOwnerID(owner))
					if recvErr != nil {
						return laravelchunkupload.ErrorResponse(recvErr)
					}
					return laravelchunkupload.Response(save)
				})
				route.Get("/upload", func(r *web.Request) *web.Response {
					owner := r.Header.Get("X-Owner-ID")
					name := r.URL.Query().Get("flowFilename")
					if name == "" {
						name = r.URL.Query().Get("resumableFilename")
					}
					exists, hasErr := laravelchunkupload.HasChunkForOwner(r, name, owner)
					if hasErr != nil {
						return laravelchunkupload.ErrorResponse(hasErr)
					}
					if !exists {
						return web.NoContent()
					}
					return web.JSON(map[string]any{"status": true})
				})
			},
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}

	// Owner A uploads chunk 1 of 2 via Flow.js.
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	_ = w.WriteField("flowIdentifier", "shared-flow-id")
	_ = w.WriteField("flowChunkNumber", "1")
	_ = w.WriteField("flowTotalChunks", "2")
	_ = w.WriteField("flowFilename", "clip.mp4")
	p, _ := w.CreateFormFile("file", "clip.mp4")
	_, _ = p.Write([]byte("chunk1"))
	_ = w.Close()

	postReq := httptest.NewRequest(http.MethodPost, "/api/upload", &body)
	postReq.Header.Set("Content-Type", w.FormDataContentType())
	postReq.Header.Set("X-Owner-ID", "user-A")
	postRec := httptest.NewRecorder()
	app.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusOK {
		t.Fatalf("POST status = %d, body=%s", postRec.Code, postRec.Body.String())
	}

	// Owner A GET probe returns 200; Owner B GET probe returns 204!
	probe := func(owner string) int {
		req := httptest.NewRequest(http.MethodGet, "/api/upload?flowIdentifier=shared-flow-id&flowChunkNumber=1&flowTotalChunks=2&flowFilename=clip.mp4", nil)
		req.Header.Set("X-Owner-ID", owner)
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := probe("user-A"); code != http.StatusOK {
		t.Fatalf("owner A probe = %d, want 200", code)
	}
	if code := probe("user-B"); code != http.StatusNoContent {
		t.Fatalf("owner B probe = %d, want 204", code)
	}
}

func TestAdapterDiskStoreSanitizesErrorMessages(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	localRoot := t.TempDir()
	disk, err := storage.New(config.Filesystems{
		Default: "local",
		Disks:   map[string]config.Disk{"local": config.LocalDisk{Root: localRoot}},
	}, localRoot, nil)
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}
	ds, err := laravelchunkupload.NewDiskStore(disk, "chunks")
	if err != nil {
		t.Fatalf("NewDiskStore: %v", err)
	}
	// Trigger a read error from a failing io.Reader; message must not leak staging temp paths.
	_, err = ds.WriteAtomic(ctx, "a/b.part", failingReader{}, 1024)
	if !errors.Is(err, chunkupload.ErrChunkSave) {
		t.Fatalf("WriteAtomic err = %v, want ErrChunkSave", err)
	}
	if strings.Contains(err.Error(), os.TempDir()) || strings.Contains(err.Error(), "/secret/raw/path") {
		t.Fatalf("sanitized error leaked raw path: %q", err.Error())
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, &os.PathError{Op: "read", Path: "/secret/raw/path", Err: os.ErrPermission}
}

func TestRecheckApplyRequestLimitsPreservesZeroAndGetProbeSkipsBody(t *testing.T) {
	t.Parallel()
	cfg := laravelchunkupload.DefaultConfig()
	cfg.Limits.MaxChunkSize = 512

	// Explicit 0 limits must NEVER be raised by ApplyRequestLimits.
	reqZero := web.NewRequest(httptest.NewRequest(http.MethodPost, "/upload", nil))
	reqZero.SetLimits(web.Limits{Body: 0, Uploads: 0, Fields: 0, Files: 0})
	laravelchunkupload.ApplyRequestLimits(reqZero, cfg)
	gotZero := reqZero.Limits()
	if gotZero.Body != 0 || gotZero.Uploads != 0 || gotZero.Fields != 0 || gotZero.Files != 0 {
		t.Fatalf("ApplyRequestLimits raised explicit zero limits: %+v", gotZero)
	}

	// Negative (web.NoLimit) limits MUST be tightened to finite package caps.
	reqUnlim := web.NewRequest(httptest.NewRequest(http.MethodPost, "/upload", nil))
	reqUnlim.SetLimits(web.Limits{Body: web.NoLimit, Uploads: web.NoLimit, Fields: web.NoLimit, Files: web.NoLimit})
	laravelchunkupload.ApplyRequestLimits(reqUnlim, cfg)
	gotUnlim := reqUnlim.Limits()
	if gotUnlim.Files != 1 || gotUnlim.Fields != 128 || gotUnlim.Uploads != 512+(1<<20) || gotUnlim.Body != 1<<20 {
		t.Fatalf("ApplyRequestLimits did not tighten NoLimit properly: %+v", gotUnlim)
	}

	// GET HasChunk probe reads only headers/query and does not bind a multipart/form body.
	app, _ := newTestApp(t, nil)
	getReq := httptest.NewRequest(http.MethodGet, "/api/upload?resumableIdentifier=get-only&resumableChunkNumber=1&resumableTotalChunks=2&resumableFilename=a.bin", strings.NewReader("not-valid-multipart"))
	getReq.Header.Set("Content-Type", "multipart/form-data; boundary=missing")
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, getReq)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("GET probe with raw body status = %d, want 204; body=%s", rec.Code, rec.Body.String())
	}
}
