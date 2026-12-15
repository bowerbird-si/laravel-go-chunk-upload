package chunkupload_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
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

func TestSecurityPathTraversalNeverEscapesChunksDir(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cs, baseDir := newTestStorage(t)
	chunksRoot := filepath.Join(baseDir, "chunks")

	hostileIDs := []string{
		"../../../etc/passwd",
		`..\..\..\windows\system32\config`,
		"/absolute/path/escape",
		"....//....//secret",
		"..",
		".",
		"CON",
		"abc\u00ADde\u200Df/../x",
	}

	for i, id := range hostileIDs {
		req := &chunkupload.Request{
			Params: map[string]string{
				"dzuuid":            id,
				"dzchunkindex":      "0",
				"dztotalchunkcount": "2",
			},
			SessionID: "../../evil-session",
			File:      chunkupload.NewBytesChunk("../../evil-file.txt", "text/plain", []byte("chunk-data")),
		}
		recv, err := chunkupload.NewFileReceiver(req, cs)
		if err != nil {
			t.Fatalf("case %d NewFileReceiver: %v", i, err)
		}
		if _, err := recv.Receive(ctx); err != nil {
			t.Fatalf("case %d Receive: %v", i, err)
		}
	}

	// Verify that nothing was created in baseDir outside chunksRoot and every path
	// inside chunksRoot contains only safe hex/numeric segments.
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		t.Fatalf("ReadDir baseDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "chunks" {
		t.Fatalf("unexpected entries in baseDir outside chunks/: %v", entries)
	}

	err = filepath.WalkDir(chunksRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == chunksRoot {
			return nil
		}
		rel, err := filepath.Rel(chunksRoot, p)
		if err != nil {
			return err
		}
		if strings.HasPrefix(rel, "..") {
			t.Fatalf("escaped chunks root: %s", p)
		}
		if strings.Contains(rel, "etc") || strings.Contains(rel, "passwd") || strings.Contains(rel, "evil") {
			t.Fatalf("raw client input leaked into filesystem path: %s", rel)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}

	// NUL bytes in identifiers or filenames must be rejected outright.
	nulReq := &chunkupload.Request{
		Params: map[string]string{
			"dzuuid":            "abc\x00def",
			"dzchunkindex":      "0",
			"dztotalchunkcount": "2",
		},
		File: chunkupload.NewBytesChunk("ok.txt", "text/plain", []byte("x")),
	}
	recv, err := chunkupload.NewFileReceiver(nulReq, cs)
	if err != nil {
		t.Fatalf("NewFileReceiver nul: %v", err)
	}
	if _, err := recv.Receive(ctx); !errors.Is(err, chunkupload.ErrInvalidUploadID) {
		t.Fatalf("NUL upload id err = %v, want ErrInvalidUploadID", err)
	}

	// Escaping ChunksDir in Config must fail closed.
	for _, badDir := range []string{"", "/", "../escape", "chunks/../../escape", `chunks\sub`, "chunks\x00bad", "chunks."} {
		cfg := chunkupload.DefaultConfig()
		cfg.ChunksDir = badDir
		if err := cfg.Validate(); !errors.Is(err, chunkupload.ErrInvalidConfig) {
			t.Errorf("Config.Validate(%q) = %v, want ErrInvalidConfig", badDir, err)
		}
	}
}

func TestSecurityQuotasEnforcedBeforeWriting(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. Chunk size quota enforced on both declared and actual bytes.
	t.Run("max chunk size", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t, func(c *chunkupload.Config) {
			c.Limits.MaxChunkSize = 10
			c.Limits.MaxTotalSize = 50
		})
		req := &chunkupload.Request{
			Params: map[string]string{
				"dzuuid":            "quota-chunk",
				"dzchunkindex":      "0",
				"dztotalchunkcount": "2",
			},
			// Lie about Size (-1) to ensure streaming LimitReader still catches overflow.
			File: &chunkupload.UploadedChunk{
				OriginalName: "big.bin",
				Size:         -1,
				Open: func() (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("A"), 11))), nil
				},
			},
		}
		recv, err := chunkupload.NewFileReceiver(req, cs)
		if err != nil {
			t.Fatalf("NewFileReceiver: %v", err)
		}
		if _, err := recv.Receive(ctx); !errors.Is(err, chunkupload.ErrChunkSizeExceeded) {
			t.Fatalf("err = %v, want ErrChunkSizeExceeded", err)
		}
		files, err := cs.FilesByDirectory(ctx, "", true, nil)
		if err != nil || len(files) != 0 {
			t.Fatalf("expected 0 stored part files after rejection, got %d (err=%v)", len(files), err)
		}
	})

	// 2. Total size quota enforced cumulatively across chunks even without declared total.
	t.Run("max total size cumulative", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t, func(c *chunkupload.Config) {
			c.Limits.MaxChunkSize = 10
			c.Limits.MaxTotalSize = 15
		})
		for i := range 2 {
			req := &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "quota-total",
					"dzchunkindex":      fmt.Sprintf("%d", i),
					"dztotalchunkcount": "2",
				},
				File: chunkupload.NewBytesChunk("big.bin", "application/octet-stream", bytes.Repeat([]byte("B"), 10)),
			}
			recv, err := chunkupload.NewFileReceiver(req, cs)
			if err != nil {
				t.Fatalf("chunk %d receiver: %v", i, err)
			}
			_, err = recv.Receive(ctx)
			if i == 0 && err != nil {
				t.Fatalf("chunk 0 unexpected err: %v", err)
			}
			if i == 1 && !errors.Is(err, chunkupload.ErrTotalSizeExceeded) {
				t.Fatalf("chunk 1 err = %v, want ErrTotalSizeExceeded", err)
			}
		}
	})

	// 3. Chunk count quota enforced for both parallel and Content-Range uploads.
	t.Run("max chunks count", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t, func(c *chunkupload.Config) {
			c.Limits.MaxChunks = 3
		})
		req := &chunkupload.Request{
			Params: map[string]string{
				"dzuuid":            "quota-count",
				"dzchunkindex":      "0",
				"dztotalchunkcount": "4",
			},
			File: chunkupload.NewBytesChunk("many.bin", "application/octet-stream", []byte("a")),
		}
		recv, err := chunkupload.NewFileReceiver(req, cs)
		if err != nil {
			t.Fatalf("receiver: %v", err)
		}
		if _, err := recv.Receive(ctx); !errors.Is(err, chunkupload.ErrChunkCountExceeded) {
			t.Fatalf("parallel err = %v, want ErrChunkCountExceeded", err)
		}

		// Content-Range tiny-chunk flood (> MaxChunks=3) must also fail closed!
		for i := range 4 {
			crReq := &chunkupload.Request{
				Headers: map[string]string{
					"Content-Range": fmt.Sprintf("bytes %d-%d/4", i, i),
				},
				SessionID: "sess-cr-flood",
				File:      chunkupload.NewBytesChunk("tiny.bin", "application/octet-stream", []byte("x")),
			}
			crRecv, err := chunkupload.NewFileReceiver(crReq, cs)
			if err != nil {
				t.Fatalf("cr %d receiver: %v", i, err)
			}
			_, err = crRecv.Receive(ctx)
			if i < 3 && err != nil {
				t.Fatalf("cr %d unexpected err: %v", i, err)
			}
			if i == 3 && !errors.Is(err, chunkupload.ErrChunkCountExceeded) {
				t.Fatalf("cr 3 err = %v, want ErrChunkCountExceeded", err)
			}
		}
	})
}

func TestSecurityContentRangeValidationAndOverlapRejection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cs, _ := newTestStorage(t)

	// Overflowing Content-Range -> ErrContentRangeTooLarge
	overflowReq := &chunkupload.Request{
		Headers: map[string]string{
			"Content-Range": "bytes 0-100/9999999999999999999999999999999999999999999999",
		},
		File: chunkupload.NewBytesChunk("f.bin", "application/octet-stream", []byte("a")),
	}
	if _, err := chunkupload.NewFileReceiver(overflowReq, cs); !errors.Is(err, chunkupload.ErrContentRangeTooLarge) {
		t.Fatalf("overflow err = %v, want ErrContentRangeTooLarge", err)
	}

	// Out-of-range / inverted / zero-total Content-Range -> ErrInvalidContentRange
	for _, hdr := range []string{
		"bytes 10-5/20",
		"bytes 0-20/20",
		"bytes 0-25/20",
		"bytes 0-0/0",
	} {
		req := &chunkupload.Request{
			Headers: map[string]string{"Content-Range": hdr},
			File:    chunkupload.NewBytesChunk("f.bin", "application/octet-stream", []byte("a")),
		}
		if _, err := chunkupload.NewFileReceiver(req, cs); !errors.Is(err, chunkupload.ErrInvalidContentRange) {
			t.Errorf("header %q err = %v, want ErrInvalidContentRange", hdr, err)
		}
	}

	// Payload size mismatching Content-Range length -> ErrInvalidContentRange
	mismatchReq := &chunkupload.Request{
		Headers:   map[string]string{"Content-Range": "bytes 0-9/20"},
		SessionID: "sess-mismatch",
		File:      chunkupload.NewBytesChunk("f.bin", "application/octet-stream", []byte("short")),
	}
	recv, err := chunkupload.NewFileReceiver(mismatchReq, cs)
	if err != nil {
		t.Fatalf("mismatch receiver: %v", err)
	}
	if _, err := recv.Receive(ctx); !errors.Is(err, chunkupload.ErrInvalidContentRange) {
		t.Fatalf("mismatch err = %v, want ErrInvalidContentRange", err)
	}

	// Overlapping and gapped ranges rejected after chunk 1 succeeds.
	sendCR := func(hdr string, data []byte) error {
		req := &chunkupload.Request{
			Headers:   map[string]string{"Content-Range": hdr},
			SessionID: "sess-overlap",
			File:      chunkupload.NewBytesChunk("seq.bin", "application/octet-stream", data),
		}
		r, err := chunkupload.NewFileReceiver(req, cs)
		if err != nil {
			return err
		}
		_, err = r.Receive(ctx)
		return err
	}

	if err := sendCR("bytes 0-9/20", bytes.Repeat([]byte("1"), 10)); err != nil {
		t.Fatalf("first chunk failed: %v", err)
	}
	// Overlapping: starts at 5 when 10 bytes were already received.
	if err := sendCR("bytes 5-14/20", bytes.Repeat([]byte("2"), 10)); !errors.Is(err, chunkupload.ErrInvalidContentRange) {
		t.Fatalf("overlap err = %v, want ErrInvalidContentRange", err)
	}
	// Gapped: starts at 12 when expected offset is 10.
	if err := sendCR("bytes 12-19/20", bytes.Repeat([]byte("2"), 8)); !errors.Is(err, chunkupload.ErrInvalidContentRange) {
		t.Fatalf("gap err = %v, want ErrInvalidContentRange", err)
	}
	// Exact contiguous continuation still succeeds cleanly!
	if err := sendCR("bytes 10-19/20", bytes.Repeat([]byte("2"), 10)); err != nil {
		t.Fatalf("valid continuation failed after rejected overlap/gap: %v", err)
	}
}

func TestSecurityParallelMergeAtomicUnderConcurrency(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cs, _ := newTestStorage(t)

	const numChunks = 16
	chunks := make([][]byte, numChunks)
	var expected bytes.Buffer
	for i := range numChunks {
		chunk := []byte(fmt.Sprintf("[CHUNK-%02d:%s]", i+1, strings.Repeat("x", 64)))
		chunks[i] = chunk
		expected.Write(chunk)
	}

	var finishedCount atomic.Int32
	var mergedData []byte
	var mergeMu sync.Mutex
	var wg sync.WaitGroup
	errs := make(chan error, numChunks)

	for i := range numChunks {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "concurrent-merge-uuid",
					"dzchunkindex":      fmt.Sprintf("%d", idx),
					"dztotalchunkcount": fmt.Sprintf("%d", numChunks),
				},
				SessionID: "sess-concurrent",
				File:      chunkupload.NewBytesChunk("parallel.bin", "application/octet-stream", chunks[idx]),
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
				finishedCount.Add(1)
				data, readErr := save.File().ReadAll(ctx, 1<<20)
				if readErr != nil {
					errs <- readErr
					return
				}
				mergeMu.Lock()
				mergedData = data
				mergeMu.Unlock()
			}
		}(i)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent upload error: %v", err)
	}
	if finishedCount.Load() != 1 {
		t.Fatalf("expected exactly 1 finished winner, got %d", finishedCount.Load())
	}
	if !bytes.Equal(mergedData, expected.Bytes()) {
		t.Fatalf("merged content mismatch: got %d bytes, want %d bytes", len(mergedData), expected.Len())
	}
}

func TestSecurityClearIgnoresSymlinksAndStaysInsideChunksDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink test requires Unix")
	}
	t.Parallel()
	ctx := context.Background()

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-5 * time.Hour)

	cs, baseDir := newTestStorage(t)
	cs.WithClock(func() time.Time { return now })

	outsideFile := filepath.Join(baseDir, "outside-secret.part")
	if err := os.WriteFile(outsideFile, []byte("must-not-delete"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	_ = os.Chtimes(outsideFile, oldTime, oldTime)

	outsideDir := filepath.Join(baseDir, "outside-dir")
	if err := os.MkdirAll(outsideDir, 0o700); err != nil {
		t.Fatalf("mkdir outside-dir: %v", err)
	}
	outsideNested := filepath.Join(outsideDir, "nested.part")
	if err := os.WriteFile(outsideNested, []byte("must-not-delete"), 0o600); err != nil {
		t.Fatalf("write outsideNested: %v", err)
	}
	_ = os.Chtimes(outsideNested, oldTime, oldTime)

	chunksRoot := filepath.Join(baseDir, "chunks")
	if err := os.MkdirAll(chunksRoot, 0o700); err != nil {
		t.Fatalf("mkdir chunksRoot: %v", err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(chunksRoot, "link.part")); err != nil {
		t.Fatalf("symlink file: %v", err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(chunksRoot, "linkdir")); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}

	res, err := cs.Clear(ctx)
	if err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if res.Found != 0 || res.Deleted != 0 {
		t.Fatalf("Clear should ignore symlinks, got %+v", res)
	}
	if _, err := os.Stat(outsideFile); err != nil {
		t.Fatalf("outsideFile was unexpectedly removed: %v", err)
	}
	if _, err := os.Stat(outsideNested); err != nil {
		t.Fatalf("outsideNested was unexpectedly removed: %v", err)
	}
}
