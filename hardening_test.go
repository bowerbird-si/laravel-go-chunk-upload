package chunkupload_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

func TestSecurityParallelTotalChunksChangeAndDeclaredTotalMismatchRejected(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("dropzone total chunks shrink rejected", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t)

		send := func(idx, total int, body string) (*chunkupload.SaveResult, error) {
			req := &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "shrink-uuid",
					"dzchunkindex":      fmt.Sprintf("%d", idx),
					"dztotalchunkcount": fmt.Sprintf("%d", total),
				},
				SessionID: "sess-shrink",
				File:      chunkupload.NewBytesChunk("doc.bin", "application/octet-stream", []byte(body)),
			}
			recv, err := chunkupload.NewFileReceiver(req, cs)
			if err != nil {
				return nil, err
			}
			return recv.Receive(ctx)
		}

		if _, err := send(0, 3, "AAAAAA"); err != nil {
			t.Fatalf("chunk 0: %v", err)
		}
		if _, err := send(2, 3, "CCCCCC"); err != nil {
			t.Fatalf("chunk 2: %v", err)
		}
		// Maliciously lower totalChunks from 3 to 2 so part 3 would be omitted.
		if _, err := send(1, 2, "BBBBBB"); !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
			t.Fatalf("changed totalChunks err = %v, want ErrInvalidChunkParams", err)
		}
		// Original totalChunks=3 still completes cleanly with all 3 parts.
		save, err := send(1, 3, "BBBBBB")
		if err != nil || !save.IsFinished() {
			t.Fatalf("valid completion save=%v err=%v", save, err)
		}
		got, err := save.File().ReadAll(ctx, 1024)
		if err != nil || string(got) != "AAAAABBBBBCCCCCC" && string(got) != "AAAAAABBBBBBCCCCCC" {
			t.Fatalf("unexpected merged bytes: %q err=%v", string(got), err)
		}
		if string(got) != "AAAAAABBBBBBCCCCCC" {
			t.Fatalf("merged = %q, want AAAAAABBBBBBCCCCCC", string(got))
		}
	})

	t.Run("resumable declared total mismatch rejected", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t)

		send := func(num int, body string) (*chunkupload.SaveResult, error) {
			req := &chunkupload.Request{
				Params: map[string]string{
					"resumableIdentifier":  "decl-mismatch",
					"resumableChunkNumber": fmt.Sprintf("%d", num),
					"resumableTotalChunks": "2",
					"resumableTotalSize":   "10",
				},
				SessionID: "sess-decl",
				File:      chunkupload.NewBytesChunk("doc.bin", "application/octet-stream", []byte(body)),
			}
			recv, err := chunkupload.NewFileReceiver(req, cs)
			if err != nil {
				return nil, err
			}
			return recv.Receive(ctx)
		}

		if _, err := send(1, "AAAA"); err != nil {
			t.Fatalf("chunk 1: %v", err)
		}
		// Total is 8 bytes, not declared 10 bytes.
		if _, err := send(2, "BBBB"); !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
			t.Fatalf("declared total mismatch err = %v, want ErrInvalidChunkParams", err)
		}
	})

	t.Run("ng-file-upload currentChunkSize and totalSize enforced", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t)

		// _currentChunkSize says 5, body has 4 bytes -> rejected.
		badReq := &chunkupload.Request{
			Params: map[string]string{
				"_chunkNumber":      "0",
				"_chunkSize":        "5",
				"_currentChunkSize": "5",
				"_totalSize":        "10",
			},
			SessionID: "sess-ng",
			File:      chunkupload.NewBytesChunk("ng.bin", "application/octet-stream", []byte("1234")),
		}
		recv, err := chunkupload.NewFileReceiver(badReq, cs)
		if err != nil {
			t.Fatalf("NewFileReceiver: %v", err)
		}
		if _, err := recv.Receive(ctx); !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
			t.Fatalf("ng currentChunkSize mismatch err = %v, want ErrInvalidChunkParams", err)
		}

		// Chunk 0 has 5 bytes, chunk 1 declares _currentChunkSize=4 and sends 4 bytes,
		// so total assembled = 9 != _totalSize=10 -> rejected at final chunk!
		okReq0 := &chunkupload.Request{
			Params: map[string]string{
				"_chunkNumber":      "0",
				"_chunkSize":        "5",
				"_currentChunkSize": "5",
				"_totalSize":        "10",
			},
			SessionID: "sess-ng-2",
			File:      chunkupload.NewBytesChunk("ng.bin", "application/octet-stream", []byte("12345")),
		}
		recv0, _ := chunkupload.NewFileReceiver(okReq0, cs)
		if _, err := recv0.Receive(ctx); err != nil {
			t.Fatalf("ng chunk 0: %v", err)
		}
		badReq1 := &chunkupload.Request{
			Params: map[string]string{
				"_chunkNumber":      "1",
				"_chunkSize":        "5",
				"_currentChunkSize": "4",
				"_totalSize":        "10",
			},
			SessionID: "sess-ng-2",
			File:      chunkupload.NewBytesChunk("ng.bin", "application/octet-stream", []byte("6789")),
		}
		recv1, _ := chunkupload.NewFileReceiver(badReq1, cs)
		if _, err := recv1.Receive(ctx); !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
			t.Fatalf("ng final total mismatch err = %v, want ErrInvalidChunkParams", err)
		}
	})
}

func TestSecurityCrossInstanceLockingAndContextCancel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	baseDir := t.TempDir()

	storeA, err := chunkupload.NewLocalStore(baseDir, "chunks")
	if err != nil {
		t.Fatalf("NewLocalStore A: %v", err)
	}
	storeB, err := chunkupload.NewLocalStore(baseDir, "chunks")
	if err != nil {
		t.Fatalf("NewLocalStore B: %v", err)
	}
	csA, err := chunkupload.NewChunkStorage(storeA, chunkupload.DefaultConfig())
	if err != nil {
		t.Fatalf("NewChunkStorage A: %v", err)
	}
	csB, err := chunkupload.NewChunkStorage(storeB, chunkupload.DefaultConfig())
	if err != nil {
		t.Fatalf("NewChunkStorage B: %v", err)
	}

	// Verify context cancellation aborts lock wait promptly.
	key := strings.Repeat("a", 64)
	unlock, err := storeA.Lock(ctx, key)
	if err != nil {
		t.Fatalf("Lock A: %v", err)
	}
	cancelCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if _, err := storeA.Lock(cancelCtx, key); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("contended Lock err = %v, want DeadlineExceeded", err)
	}
	unlock()

	// Concurrent parallel upload spread across two independent LocalStore instances.
	const numChunks = 10
	var expected bytes.Buffer
	chunks := make([][]byte, numChunks)
	for i := range numChunks {
		chunks[i] = []byte(fmt.Sprintf("[PART-%02d]", i+1))
		expected.Write(chunks[i])
	}

	var winners atomic.Int32
	var merged []byte
	var mu sync.Mutex
	var wg sync.WaitGroup
	errs := make(chan error, numChunks)

	for i := range numChunks {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cs := csA
			if idx%2 == 1 {
				cs = csB
			}
			req := &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "two-stores-uuid",
					"dzchunkindex":      fmt.Sprintf("%d", idx),
					"dztotalchunkcount": fmt.Sprintf("%d", numChunks),
				},
				SessionID: "sess-two",
				File:      chunkupload.NewBytesChunk("shared.bin", "application/octet-stream", chunks[idx]),
			}
			recv, err := chunkupload.NewFileReceiver(req, cs)
			if err != nil {
				errs <- err
				return
			}
			save, err := recv.Receive(ctx)
			if err != nil {
				errs <- err
				return
			}
			if save.IsFinished() {
				winners.Add(1)
				data, readErr := save.File().ReadAll(ctx, 1<<20)
				if readErr != nil {
					errs <- readErr
					return
				}
				mu.Lock()
				merged = data
				mu.Unlock()
			}
		}(i)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent multi-store error: %v", err)
	}
	if winners.Load() != 1 {
		t.Fatalf("winners = %d, want 1", winners.Load())
	}
	if !bytes.Equal(merged, expected.Bytes()) {
		t.Fatalf("merged mismatch: got %q, want %q", string(merged), expected.String())
	}
}

type refreshAfterListStore struct {
	chunkupload.Store
	onList func()
	once   sync.Once
}

func (s *refreshAfterListStore) ListFiles(ctx context.Context, relDir string, recursive bool) ([]chunkupload.FileMeta, error) {
	metas, err := s.Store.ListFiles(ctx, relDir, recursive)
	if err == nil && relDir == "" && recursive {
		s.once.Do(s.onList)
	}
	return metas, err
}

func TestSecurityClearRechecksAgeUnderLockAndRestrictsStateCleanup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-5 * time.Hour)

	baseDir := t.TempDir()
	local, err := chunkupload.NewLocalStore(baseDir, "chunks")
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}

	// Write a recognized 64-hex upload part and age it past cutoff.
	uploadKey := strings.Repeat("b", 64)
	layout, _ := chunkupload.NewStorageLayout("chunks")
	partRel, _ := layout.PartPathForKey(uploadKey, 1)
	if _, err := local.WriteAtomic(ctx, partRel, strings.NewReader("fresh-payload"), 1024); err != nil {
		t.Fatalf("WriteAtomic part: %v", err)
	}
	partFull := filepath.Join(baseDir, "chunks", filepath.FromSlash(partRel))
	if err := os.Chtimes(partFull, oldTime, oldTime); err != nil {
		t.Fatalf("Chtimes old: %v", err)
	}

	// Also plant an unrelated `.state` file outside a 64-hex upload dir and age it.
	otherState := filepath.Join(baseDir, "chunks", "custom", ".state")
	if err := os.MkdirAll(filepath.Dir(otherState), 0o700); err != nil {
		t.Fatalf("mkdir custom: %v", err)
	}
	if err := os.WriteFile(otherState, []byte("keep-me"), 0o600); err != nil {
		t.Fatalf("write otherState: %v", err)
	}
	_ = os.Chtimes(otherState, oldTime, oldTime)

	// Simulate a writer refreshing the part right after Clear lists files.
	wrapped := &refreshAfterListStore{
		Store: local,
		onList: func() {
			_ = os.Chtimes(partFull, now, now)
		},
	}
	cs, err := chunkupload.NewChunkStorage(wrapped, chunkupload.DefaultConfig())
	if err != nil {
		t.Fatalf("NewChunkStorage: %v", err)
	}
	cs.WithClock(func() time.Time { return now })

	res, err := cs.Clear(ctx)
	if err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if res.Deleted != 0 {
		t.Fatalf("Clear deleted %d files, want 0 for refreshed chunk", res.Deleted)
	}
	if _, err := os.Stat(partFull); err != nil {
		t.Fatalf("refreshed chunk part was deleted: %v", err)
	}
	if _, err := os.Stat(otherState); err != nil {
		t.Fatalf("unrecognized .state file was deleted: %v", err)
	}
}

func TestSecuritySymlinkedChunksDirRejected(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink test requires Unix")
	}
	t.Parallel()
	ctx := context.Background()

	root := t.TempDir()
	baseDir := filepath.Join(root, "app-disk")
	siblingDir := filepath.Join(root, "sibling-secret")
	if err := os.MkdirAll(baseDir, 0o700); err != nil {
		t.Fatalf("mkdir baseDir: %v", err)
	}
	if err := os.MkdirAll(siblingDir, 0o700); err != nil {
		t.Fatalf("mkdir siblingDir: %v", err)
	}
	secretFile := filepath.Join(siblingDir, "important.part")
	if err := os.WriteFile(secretFile, []byte("secret"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}
	oldTime := time.Now().Add(-24 * time.Hour)
	_ = os.Chtimes(secretFile, oldTime, oldTime)

	// Plant a symlink at baseDir/chunks -> siblingDir.
	if err := os.Symlink(siblingDir, filepath.Join(baseDir, "chunks")); err != nil {
		t.Fatalf("symlink chunks: %v", err)
	}

	store, err := chunkupload.NewLocalStore(baseDir, "chunks")
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	if _, err := store.WriteAtomic(ctx, "a/b.part", strings.NewReader("data"), 1024); !errors.Is(err, chunkupload.ErrInvalidPath) {
		t.Fatalf("WriteAtomic through symlinked chunksDir err = %v, want ErrInvalidPath", err)
	}
	cs, err := chunkupload.NewChunkStorage(store, chunkupload.DefaultConfig())
	if err != nil {
		t.Fatalf("NewChunkStorage: %v", err)
	}
	if _, err := cs.Clear(ctx); !errors.Is(err, chunkupload.ErrInvalidPath) {
		t.Fatalf("Clear through symlinked chunksDir err = %v, want ErrInvalidPath", err)
	}
	if _, err := os.Stat(secretFile); err != nil {
		t.Fatalf("sibling secret file was touched: %v", err)
	}
}

func TestSecurityCompletionRecordSurvivesConsumptionAndIdempotentRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("parallel completion survives merged file removal", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t)

		send := func(idx int, body string) (*chunkupload.SaveResult, error) {
			req := &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "replay-after-remove",
					"dzchunkindex":      fmt.Sprintf("%d", idx),
					"dztotalchunkcount": "2",
				},
				SessionID: "sess-replay",
				File:      chunkupload.NewBytesChunk("doc.txt", "text/plain", []byte(body)),
			}
			recv, err := chunkupload.NewFileReceiver(req, cs)
			if err != nil {
				return nil, err
			}
			return recv.Receive(ctx)
		}

		// Identical retry of chunk 0 succeeds; conflicting payload for chunk 0 is rejected.
		if _, err := send(0, "HELLO-"); err != nil {
			t.Fatalf("chunk 0: %v", err)
		}
		if _, err := send(0, "HELLO-"); err != nil {
			t.Fatalf("identical retry chunk 0: %v", err)
		}
		if _, err := send(0, "EVIL--"); !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
			t.Fatalf("conflicting chunk 0 err = %v, want ErrInvalidChunkParams", err)
		}

		save, err := send(1, "WORLD")
		if err != nil || !save.IsFinished() {
			t.Fatalf("final chunk: save=%v err=%v", save, err)
		}
		// Simulate consumer moving/deleting the merged file (like laravelchunkupload.Store).
		if err := save.File().Remove(ctx); err != nil {
			t.Fatalf("Remove merged file: %v", err)
		}
		// Replay MUST still fail closed with ErrAlreadyMerged because .state persists Completed=true.
		if _, err := send(1, "WORLD"); !errors.Is(err, chunkupload.ErrAlreadyMerged) {
			t.Fatalf("replay after Remove err = %v, want ErrAlreadyMerged", err)
		}
		if _, err := send(0, "HELLO-"); !errors.Is(err, chunkupload.ErrAlreadyMerged) {
			t.Fatalf("chunk 0 replay after Remove err = %v, want ErrAlreadyMerged", err)
		}
	})

	t.Run("sequential Content-Range offset-zero retry and completion immutability", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t)

		sendCR := func(cr, body string) (*chunkupload.SaveResult, error) {
			req := &chunkupload.Request{
				Headers:   map[string]string{"Content-Range": cr},
				SessionID: "sess-cr-imm",
				File:      chunkupload.NewBytesChunk("imm.txt", "text/plain", []byte(body)),
			}
			recv, err := chunkupload.NewFileReceiver(req, cs)
			if err != nil {
				return nil, err
			}
			return recv.Receive(ctx)
		}

		if _, err := sendCR("bytes 0-4/10", "AAAAA"); err != nil {
			t.Fatalf("chunk 0: %v", err)
		}
		// Identical offset-0 retry is accepted idempotently.
		if save, err := sendCR("bytes 0-4/10", "AAAAA"); err != nil || save.IsFinished() {
			t.Fatalf("identical offset-0 retry: save=%v err=%v", save, err)
		}
		// Conflicting offset-0 replacement is rejected.
		if _, err := sendCR("bytes 0-4/10", "XXXXX"); !errors.Is(err, chunkupload.ErrInvalidContentRange) {
			t.Fatalf("conflicting offset-0 err = %v, want ErrInvalidContentRange", err)
		}
		// Complete upload and hold SavedFile.
		save, err := sendCR("bytes 5-9/10", "BBBBB")
		if err != nil || !save.IsFinished() {
			t.Fatalf("final chunk: save=%v err=%v", save, err)
		}
		// Offset-0 retry after completion returns ErrAlreadyMerged and NEVER touches SavedFile!
		if _, err := sendCR("bytes 0-4/10", "AAAAA"); !errors.Is(err, chunkupload.ErrAlreadyMerged) {
			t.Fatalf("post-completion offset-0 retry err = %v, want ErrAlreadyMerged", err)
		}
		got, err := save.File().ReadAll(ctx, 1024)
		if err != nil || string(got) != "AAAAABBBBB" {
			t.Fatalf("SavedFile corrupted after retry: got=%q err=%v", string(got), err)
		}
	})
}

func TestSecurityDistinctUploadKeysAcrossProtocolsAndOwnerID(t *testing.T) {
	t.Parallel()
	cfg := chunkupload.DefaultConfig()
	factory := chunkupload.DefaultHandlerFactory()

	pluploadReq := &chunkupload.Request{
		SessionID: "same-session",
		Params:    map[string]string{"chunk": "0", "chunks": "2"},
	}
	simpleReq := &chunkupload.Request{
		SessionID: "same-session",
		Params:    map[string]string{"chunk_number": "1", "chunks": "2"},
	}
	ngReq := &chunkupload.Request{
		SessionID: "same-session",
		Params: map[string]string{
			"_chunkNumber":      "0",
			"_chunkSize":        "10",
			"_currentChunkSize": "10",
			"_totalSize":        "20",
		},
	}

	hPl, err := factory.Detect(pluploadReq, "shared.bin", cfg)
	if err != nil {
		t.Fatalf("detect plupload: %v", err)
	}
	hSimple, err := factory.Detect(simpleReq, "shared.bin", cfg)
	if err != nil {
		t.Fatalf("detect simple: %v", err)
	}
	hNg, err := factory.Detect(ngReq, "shared.bin", cfg)
	if err != nil {
		t.Fatalf("detect ng: %v", err)
	}

	if hPl.UploadKey() == hSimple.UploadKey() || hPl.UploadKey() == hNg.UploadKey() || hSimple.UploadKey() == hNg.UploadKey() {
		t.Fatalf("protocol keys collided: plupload=%s simple=%s ng=%s", hPl.UploadKey(), hSimple.UploadKey(), hNg.UploadKey())
	}

	// Authenticated OwnerID isolates two users behind the same NAT IP + User-Agent.
	cs, _ := newTestStorage(t)
	ctx := context.Background()
	makeReq := func(body string) *chunkupload.Request {
		return &chunkupload.Request{
			ClientIP:  "203.0.113.10",
			UserAgent: "SharedBrowser/1.0",
			Headers:   map[string]string{"Content-Range": "bytes 0-4/5"},
			File:      chunkupload.NewBytesChunk("avatar.png", "image/png", []byte(body)),
		}
	}
	rA, err := chunkupload.NewFileReceiver(makeReq("USERA"), cs, chunkupload.WithOwnerID("user-1"))
	if err != nil {
		t.Fatalf("NewFileReceiver A: %v", err)
	}
	rB, err := chunkupload.NewFileReceiver(makeReq("USERB"), cs, chunkupload.WithOwnerID("user-2"))
	if err != nil {
		t.Fatalf("NewFileReceiver B: %v", err)
	}
	if rA.Handler().UploadKey() == rB.Handler().UploadKey() {
		t.Fatalf("OwnerID did not isolate upload keys: %s", rA.Handler().UploadKey())
	}
	saveA, err := rA.Receive(ctx)
	if err != nil || !saveA.IsFinished() {
		t.Fatalf("Receive A: %v", err)
	}
	saveB, err := rB.Receive(ctx)
	if err != nil || !saveB.IsFinished() {
		t.Fatalf("Receive B: %v", err)
	}
	dataA, _ := saveA.File().ReadAll(ctx, 1024)
	dataB, _ := saveB.File().ReadAll(ctx, 1024)
	if string(dataA) != "USERA" || string(dataB) != "USERB" {
		t.Fatalf("cross-owner contamination: A=%q B=%q", string(dataA), string(dataB))
	}
}

func TestSecurityRequestFromHTTPWholeBodyBudgetAndHeaders(t *testing.T) {
	t.Parallel()
	limits := chunkupload.DefaultLimits()
	limits.MaxChunkSize = 1024
	limits.MaxTotalSize = 4096
	limits.MaxChunks = 16

	t.Run("duplicate Content-Range header rejected", func(t *testing.T) {
		t.Parallel()
		httpReq := httptest.NewRequest(http.MethodPost, "/upload", nil)
		httpReq.Header.Add("Content-Range", "bytes 0-4/10")
		httpReq.Header.Add("Content-Range", "bytes 5-9/10")
		_, cleanup, err := chunkupload.RequestFromHTTP(httpReq, "file", limits)
		defer cleanup()
		if !errors.Is(err, chunkupload.ErrInvalidContentRange) {
			t.Fatalf("duplicate Content-Range err = %v, want ErrInvalidContentRange", err)
		}
	})

	t.Run("unexpected extra file part rejected", func(t *testing.T) {
		t.Parallel()
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		p1, _ := w.CreateFormFile("other", "skip.bin")
		_, _ = p1.Write([]byte("unexpected"))
		p2, _ := w.CreateFormFile("file", "real.bin")
		_, _ = p2.Write([]byte("ok"))
		_ = w.Close()

		httpReq := httptest.NewRequest(http.MethodPost, "/upload", &body)
		httpReq.Header.Set("Content-Type", w.FormDataContentType())
		_, cleanup, err := chunkupload.RequestFromHTTP(httpReq, "file", limits)
		defer cleanup()
		if !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
			t.Fatalf("unexpected file part err = %v, want ErrInvalidChunkParams", err)
		}
	})

	t.Run("whole-request byte budget enforced", func(t *testing.T) {
		t.Parallel()
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		p, _ := w.CreateFormFile("file", "huge.bin")
		// Exceeds MaxChunkSize (1024) + 1 MiB overhead.
		_, _ = p.Write(bytes.Repeat([]byte("A"), (1<<20)+4096))
		_ = w.Close()

		httpReq := httptest.NewRequest(http.MethodPost, "/upload", &body)
		httpReq.Header.Set("Content-Type", w.FormDataContentType())
		_, cleanup, err := chunkupload.RequestFromHTTP(httpReq, "file", limits)
		defer cleanup()
		if !errors.Is(err, chunkupload.ErrChunkSizeExceeded) {
			t.Fatalf("oversized multipart err = %v, want ErrChunkSizeExceeded", err)
		}
	})

	t.Run("total multipart part count capped at 128", func(t *testing.T) {
		t.Parallel()
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		for i := range 130 {
			_ = w.WriteField(fmt.Sprintf("k%d", i), "v")
		}
		_ = w.Close()

		httpReq := httptest.NewRequest(http.MethodPost, "/upload", &body)
		httpReq.Header.Set("Content-Type", w.FormDataContentType())
		_, cleanup, err := chunkupload.RequestFromHTTP(httpReq, "file", limits)
		defer cleanup()
		if !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
			t.Fatalf("too many parts err = %v, want ErrInvalidChunkParams", err)
		}
	})
}

func TestSecurityMalformedContentRangeFailsClosedInReceive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cs, _ := newTestStorage(t)

	req := &chunkupload.Request{
		Headers: map[string]string{"Content-Range": "bytes ss-ss"},
		File:    chunkupload.NewBytesChunk("bad.bin", "application/octet-stream", []byte("payload")),
	}
	// Auto-detection preserves PHP HandlerFactory fallback (SingleUploadHandler)...
	if got, err := chunkupload.DefaultHandlerFactory().DetectKind(req); err != nil || got != chunkupload.HandlerSingle {
		t.Fatalf("DetectKind = (%q, %v), want (%q, nil)", got, err, chunkupload.HandlerSingle)
	}
	// ...but Receive MUST fail closed with ErrInvalidContentRange (HTTP 416).
	recv, err := chunkupload.NewFileReceiver(req, cs)
	if err != nil {
		t.Fatalf("NewFileReceiver: %v", err)
	}
	if _, err := recv.Receive(ctx); !errors.Is(err, chunkupload.ErrInvalidContentRange) {
		t.Fatalf("Receive with malformed Content-Range err = %v, want ErrInvalidContentRange", err)
	}
}

func TestSecuritySingleUploadMeasuresActualStream(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := chunkupload.DefaultConfig()
	cfg.Limits.MaxChunkSize = 64
	cfg.Limits.MaxTotalSize = 64
	cfg.Limits.MaxChunks = 10
	store, err := chunkupload.NewLocalStore(t.TempDir(), "chunks")
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	cs, err := chunkupload.NewChunkStorage(store, cfg)
	if err != nil {
		t.Fatalf("NewChunkStorage: %v", err)
	}

	// Unknown size (-1) with stream > 64 bytes MUST be rejected.
	reqOver := &chunkupload.Request{
		File: &chunkupload.UploadedChunk{
			OriginalName: "lied.bin",
			ContentType:  "application/octet-stream",
			Size:         -1,
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("Z"), 100))), nil
			},
		},
	}
	recvOver, err := chunkupload.NewFileReceiver(reqOver, cs)
	if err != nil {
		t.Fatalf("NewFileReceiver over: %v", err)
	}
	if _, err := recvOver.Receive(ctx); !errors.Is(err, chunkupload.ErrChunkSizeExceeded) {
		t.Fatalf("unknown-size oversize single upload err = %v, want ErrChunkSizeExceeded", err)
	}

	// Understated Size (5) with stream > 64 bytes MUST also be rejected.
	reqUnder := &chunkupload.Request{
		File: &chunkupload.UploadedChunk{
			OriginalName: "understated.bin",
			ContentType:  "application/octet-stream",
			Size:         5,
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("Z"), 100))), nil
			},
		},
	}
	recvUnder, _ := chunkupload.NewFileReceiver(reqUnder, cs)
	if _, err := recvUnder.Receive(ctx); !errors.Is(err, chunkupload.ErrChunkSizeExceeded) {
		t.Fatalf("understated-size oversize single upload err = %v, want ErrChunkSizeExceeded", err)
	}

	// Valid unknown-size (-1) stream <= 64 bytes succeeds with verified Size().
	reqOk := &chunkupload.Request{
		File: &chunkupload.UploadedChunk{
			OriginalName: "ok.txt",
			ContentType:  "text/plain",
			Size:         -1,
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("verified-single")), nil
			},
		},
	}
	recvOk, _ := chunkupload.NewFileReceiver(reqOk, cs)
	save, err := recvOk.Receive(ctx)
	if err != nil || !save.IsFinished() {
		t.Fatalf("valid unknown-size single upload: save=%v err=%v", save, err)
	}
	defer func() { _ = save.File().Remove(ctx) }()
	if save.File().Size() != int64(len("verified-single")) {
		t.Fatalf("Size() = %d, want %d", save.File().Size(), len("verified-single"))
	}
	got, err := save.File().ReadAll(ctx, 1024)
	if err != nil || string(got) != "verified-single" {
		t.Fatalf("ReadAll = %q err=%v", string(got), err)
	}
}

func TestSecurityMaxInt64ByteLimitRejected(t *testing.T) {
	t.Parallel()
	lim := chunkupload.Limits{
		MaxChunkSize: math.MaxInt64,
		MaxTotalSize: math.MaxInt64,
		MaxChunks:    10,
	}
	if err := lim.Validate(); !errors.Is(err, chunkupload.ErrInvalidConfig) {
		t.Fatalf("MaxInt64 Validate err = %v, want ErrInvalidConfig", err)
	}
}

func TestFlowAndResumableRecoverAfterFinalChunkTimeout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	for _, proto := range []string{"flow", "resumable"} {
		t.Run(proto, func(t *testing.T) {
			t.Parallel()
			cfg := chunkupload.DefaultConfig()
			cfg.ParallelPollTimeout = 40 * time.Millisecond
			cfg.ParallelPollInterval = 10 * time.Millisecond
			store, err := chunkupload.NewLocalStore(t.TempDir(), "chunks")
			if err != nil {
				t.Fatalf("NewLocalStore: %v", err)
			}
			cs, err := chunkupload.NewChunkStorage(store, cfg)
			if err != nil {
				t.Fatalf("NewChunkStorage: %v", err)
			}

			makeParams := func(num int) map[string]string {
				if proto == "flow" {
					return map[string]string{
						"flowIdentifier":  "recover-id-1",
						"flowChunkNumber": fmt.Sprintf("%d", num),
						"flowTotalChunks": "2",
					}
				}
				return map[string]string{
					"resumableIdentifier":  "recover-id-1",
					"resumableChunkNumber": fmt.Sprintf("%d", num),
					"resumableTotalChunks": "2",
				}
			}

			// 1. Final chunk (2 of 2) arrives first while chunk 1 is missing -> times out and rolls back!
			req2 := &chunkupload.Request{
				Params:    makeParams(2),
				SessionID: "sess-recover",
				File:      chunkupload.NewBytesChunk("video.bin", "application/octet-stream", []byte("SECOND")),
			}
			recv2, _ := chunkupload.NewFileReceiver(req2, cs)
			if _, err := recv2.Receive(ctx); !errors.Is(err, chunkupload.ErrMissingChunkFiles) {
				t.Fatalf("premature final chunk err = %v, want ErrMissingChunkFiles", err)
			}

			// 2. Chunk 1 arrives later -> stored cleanly (not finished yet).
			req1 := &chunkupload.Request{
				Params:    makeParams(1),
				SessionID: "sess-recover",
				File:      chunkupload.NewBytesChunk("video.bin", "application/octet-stream", []byte("FIRST-")),
			}
			recv1, _ := chunkupload.NewFileReceiver(req1, cs)
			save1, err := recv1.Receive(ctx)
			if err != nil || save1.IsFinished() {
				t.Fatalf("chunk 1 after timeout: save=%v err=%v", save1, err)
			}

			// 3. Client GET probes: chunk 1 exists (true), chunk 2 was rolled back (false)!
			has1, err := chunkupload.HasChunk(ctx, &chunkupload.Request{Params: makeParams(1), SessionID: "sess-recover"}, "video.bin", cs, nil)
			if err != nil || !has1 {
				t.Fatalf("HasChunk(1) = (%v, %v), want (true, nil)", has1, err)
			}
			has2, err := chunkupload.HasChunk(ctx, &chunkupload.Request{Params: makeParams(2), SessionID: "sess-recover"}, "video.bin", cs, nil)
			if err != nil || has2 {
				t.Fatalf("HasChunk(2) = (%v, %v), want (false, nil)", has2, err)
			}

			// 4. Client retries final chunk 2 -> merges and finishes cleanly!
			recv2Retry, _ := chunkupload.NewFileReceiver(req2, cs)
			saveFinal, err := recv2Retry.Receive(ctx)
			if err != nil || !saveFinal.IsFinished() {
				t.Fatalf("final retry: save=%v err=%v", saveFinal, err)
			}
			got, err := saveFinal.File().ReadAll(ctx, 1024)
			if err != nil || string(got) != "FIRST-SECOND" {
				t.Fatalf("merged content = %q err=%v, want FIRST-SECOND", string(got), err)
			}
		})
	}
}

func TestParseClearTimestampPHPSignGrammarAndStorageHelpers(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	// PHP strtotime("-1 day 2 hours") = -22 hours; "-1 day -2 hours" = -26 hours.
	got22, err := chunkupload.ParseClearTimestamp("-1 day 2 hours", now)
	if err != nil {
		t.Fatalf("-1 day 2 hours: %v", err)
	}
	if !got22.Equal(now.Add(-22 * time.Hour)) {
		t.Fatalf("-1 day 2 hours = %v, want %v", got22, now.Add(-22*time.Hour))
	}
	got26, err := chunkupload.ParseClearTimestamp("-1 day -2 hours", now)
	if err != nil {
		t.Fatalf("-1 day -2 hours: %v", err)
	}
	if !got26.Equal(now.Add(-26 * time.Hour)) {
		t.Fatalf("-1 day -2 hours = %v, want %v", got26, now.Add(-26*time.Hour))
	}

	// ChunkStorage.Files(ctx, reject), FilesByDirectory(ctx, dir, ...), and ChunkFile.Move.
	ctx := context.Background()
	cs, _ := newTestStorage(t)
	if _, err := cs.Store().WriteAtomic(ctx, "root.part", strings.NewReader("000"), 1024); err != nil {
		t.Fatalf("write root: %v", err)
	}
	if _, err := cs.Store().WriteAtomic(ctx, "a/one.part", strings.NewReader("111"), 1024); err != nil {
		t.Fatalf("write one: %v", err)
	}
	if _, err := cs.Store().WriteAtomic(ctx, "a/two.part", strings.NewReader("222"), 1024); err != nil {
		t.Fatalf("write two: %v", err)
	}
	if _, err := cs.Store().WriteAtomic(ctx, "a/keep.txt", strings.NewReader("txt"), 1024); err != nil {
		t.Fatalf("write txt: %v", err)
	}

	rootFiles, err := cs.Files(ctx, nil)
	if err != nil {
		t.Fatalf("Files: %v", err)
	}
	if len(rootFiles) != 1 || !strings.HasSuffix(rootFiles[0].Path(), "root.part") {
		t.Fatalf("root Files = %v, want only root.part", rootFiles)
	}

	filtered, err := cs.FilesByDirectory(ctx, "a", false, func(fullPath string) bool {
		return strings.HasSuffix(fullPath, "two.part")
	})
	if err != nil {
		t.Fatalf("FilesByDirectory: %v", err)
	}
	if len(filtered) != 1 || !strings.HasSuffix(filtered[0].Path(), "one.part") {
		t.Fatalf("filtered FilesByDirectory = %v, want only one.part", filtered)
	}

	if err := filtered[0].Move(ctx, "../escape.part"); !errors.Is(err, chunkupload.ErrInvalidPath) {
		t.Fatalf("Move traversal err = %v, want ErrInvalidPath", err)
	}
	if err := filtered[0].Move(ctx, "b/moved.part"); err != nil {
		t.Fatalf("Move valid: %v", err)
	}
	if filtered[0].RelativePath() != "b/moved.part" {
		t.Fatalf("RelativePath after Move = %q, want b/moved.part", filtered[0].RelativePath())
	}
	rc, err := cs.Store().Open(ctx, "b/moved.part")
	if err != nil {
		t.Fatalf("open moved: %v", err)
	}
	movedBytes, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(movedBytes) != "111" {
		t.Fatalf("movedBytes = %q, want 111", string(movedBytes))
	}
}

type captureLogHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *captureLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureLogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}
func (h *captureLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureLogHandler) WithGroup(string) slog.Handler      { return h }

func TestParallelLoggingDefaultSilentAndEnabledFields(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	run := func(enabled bool) []slog.Record {
		capHandler := &captureLogHandler{}
		cfg := chunkupload.DefaultConfig()
		cfg.LoggingEnabled = enabled
		cfg.Logger = slog.New(capHandler)

		store, err := chunkupload.NewLocalStore(t.TempDir(), "chunks")
		if err != nil {
			t.Fatalf("NewLocalStore: %v", err)
		}
		cs, err := chunkupload.NewChunkStorage(store, cfg)
		if err != nil {
			t.Fatalf("NewChunkStorage: %v", err)
		}
		for i := range 2 {
			req := &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "log-uuid",
					"dzchunkindex":      fmt.Sprintf("%d", i),
					"dztotalchunkcount": "2",
				},
				SessionID: "sess-log",
				File:      chunkupload.NewBytesChunk("log.txt", "text/plain", []byte("abc")),
			}
			recv, _ := chunkupload.NewFileReceiver(req, cs)
			if _, err := recv.Receive(ctx); err != nil {
				t.Fatalf("chunk %d: %v", i, err)
			}
		}
		return capHandler.records
	}

	if recs := run(false); len(recs) != 0 {
		t.Fatalf("default logging emitted %d records, want 0", len(recs))
	}
	recs := run(true)
	if len(recs) == 0 {
		t.Fatalf("enabled logging emitted 0 records")
	}
	attrs := map[string]bool{}
	recs[0].Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = true
		return true
	})
	for _, want := range []string{"handler", "upload_key", "found_chunks", "total_chunks", "percentage_done"} {
		if !attrs[want] {
			t.Errorf("log record missing expected attribute %q", want)
		}
	}
}

func TestErrorStringSanitizesUnderlyingOSPath(t *testing.T) {
	t.Parallel()
	osErr := &os.PathError{Op: "open", Path: "/var/private/secret/host/path", Err: os.ErrPermission}
	wrapped := &chunkupload.Error{
		Kind: chunkupload.ErrChunkSave,
		Op:   "write",
		Err:  osErr,
	}
	if strings.Contains(wrapped.Error(), "/var/private/secret") {
		t.Fatalf("Error() leaked underlying host path: %q", wrapped.Error())
	}
	if !errors.Is(wrapped, chunkupload.ErrChunkSave) || !errors.Is(wrapped, os.ErrPermission) {
		t.Fatalf("Error() lost sentinel or cause unwrapping")
	}
}
