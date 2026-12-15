package laravelchunkupload_test

import (
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

// TestCookbookNetHTTPRecipe verifies the standalone net/http handler recipe from docs/cookbook.md.
func TestCookbookNetHTTPRecipe(t *testing.T) {
	t.Parallel()

	cfg := chunkupload.DefaultConfig()
	store, err := chunkupload.NewLocalStore(t.TempDir(), cfg.ChunksDir)
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	cs, err := chunkupload.NewChunkStorage(store, cfg)
	if err != nil {
		t.Fatalf("NewChunkStorage: %v", err)
	}

	var assembled []byte
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			data, readErr := save.File().ReadAll(r.Context(), 1<<20)
			if readErr != nil {
				http.Error(w, "read failed", http.StatusInternalServerError)
				return
			}
			assembled = data
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(save.Response())
	})

	chunks := []struct {
		index string
		body  string
	}{
		{"0", "recipe-"},
		{"1", "complete"},
	}
	for _, ch := range chunks {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		_ = mw.WriteField("dzuuid", "cookbook-http-1")
		_ = mw.WriteField("dzchunkindex", ch.index)
		_ = mw.WriteField("dztotalchunkcount", "2")
		fw, err := mw.CreateFormFile("file", "recipe.txt")
		if err != nil {
			t.Fatalf("CreateFormFile: %v", err)
		}
		_, _ = io.WriteString(fw, ch.body)
		_ = mw.Close()

		req := httptest.NewRequest(http.MethodPost, "/upload", &buf)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("chunk %s status=%d body=%s", ch.index, rec.Code, rec.Body.String())
		}
	}

	if string(assembled) != "recipe-complete" {
		t.Fatalf("assembled = %q, want %q", string(assembled), "recipe-complete")
	}
}
