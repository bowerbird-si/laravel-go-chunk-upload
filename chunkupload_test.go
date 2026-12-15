package chunkupload_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

func newTestStorage(t *testing.T, modify ...func(*chunkupload.Config)) (*chunkupload.ChunkStorage, string) {
	t.Helper()
	baseDir := t.TempDir()
	cfg := chunkupload.DefaultConfig()
	for _, fn := range modify {
		if fn != nil {
			fn(&cfg)
		}
	}
	store, err := chunkupload.NewLocalStore(baseDir, cfg.ChunksDir)
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	cs, err := chunkupload.NewChunkStorage(store, cfg)
	if err != nil {
		t.Fatalf("NewChunkStorage: %v", err)
	}
	return cs, baseDir
}

func TestHandlerFactoryDetectionOrderAndCustomization(t *testing.T) {
	t.Parallel()

	factory := chunkupload.DefaultHandlerFactory()
	wantOrder := []chunkupload.HandlerKind{
		chunkupload.HandlerContentRange,
		chunkupload.HandlerChunksInRequest,
		chunkupload.HandlerFlowJS,
		chunkupload.HandlerResumableJS,
		chunkupload.HandlerDropZone,
		chunkupload.HandlerChunksInRequestSimple,
		chunkupload.HandlerNgFileUpload,
	}
	gotOrder := factory.Handlers()
	if len(gotOrder) != len(wantOrder) {
		t.Fatalf("handlers len=%d, want %d", len(gotOrder), len(wantOrder))
	}
	for i := range wantOrder {
		if gotOrder[i] != wantOrder[i] {
			t.Fatalf("handler[%d] = %q, want %q", i, gotOrder[i], wantOrder[i])
		}
	}

	cases := []struct {
		name string
		req  *chunkupload.Request
		want chunkupload.HandlerKind
	}{
		{
			name: "content-range takes priority over plupload",
			req: &chunkupload.Request{
				Headers: map[string]string{"Content-Range": "bytes 0-9/20"},
				Params:  map[string]string{"chunk": "0", "chunks": "2"},
			},
			want: chunkupload.HandlerContentRange,
		},
		{
			name: "plupload",
			req: &chunkupload.Request{
				Params: map[string]string{"chunk": "0", "chunks": "3"},
			},
			want: chunkupload.HandlerChunksInRequest,
		},
		{
			name: "flow-js",
			req: &chunkupload.Request{
				Params: map[string]string{
					"flowChunkNumber": "1",
					"flowTotalChunks": "3",
					"flowIdentifier":  "upload-123",
				},
			},
			want: chunkupload.HandlerFlowJS,
		},
		{
			name: "resumable-js",
			req: &chunkupload.Request{
				Params: map[string]string{
					"resumableChunkNumber": "1",
					"resumableTotalChunks": "3",
					"resumableIdentifier":  "upload-123",
				},
			},
			want: chunkupload.HandlerResumableJS,
		},
		{
			name: "dropzone",
			req: &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "dz-uuid-1",
					"dzchunkindex":      "0",
					"dztotalchunkcount": "3",
				},
			},
			want: chunkupload.HandlerDropZone,
		},
		{
			name: "simple-uploader",
			req: &chunkupload.Request{
				Params: map[string]string{
					"chunkNumber": "1",
					"totalChunks": "4",
				},
			},
			want: chunkupload.HandlerChunksInRequestSimple,
		},
		{
			name: "ng-file-upload",
			req: &chunkupload.Request{
				Params: map[string]string{
					"_chunkNumber":      "0",
					"_totalSize":        "5000",
					"_chunkSize":        "500",
					"_currentChunkSize": "500",
				},
			},
			want: chunkupload.HandlerNgFileUpload,
		},
		{
			name: "ng-file-upload non-digit falls back to single",
			req: &chunkupload.Request{
				Params: map[string]string{
					"_chunkNumber":      "xx",
					"_totalSize":        "xx",
					"_chunkSize":        "xx",
					"_currentChunkSize": "xx",
				},
			},
			want: chunkupload.HandlerSingle,
		},
		{
			name: "invalid content-range format falls back to single",
			req: &chunkupload.Request{
				Headers: map[string]string{"Content-Range": "bytes ss-ss"},
			},
			want: chunkupload.HandlerSingle,
		},
		{
			name: "plain single upload",
			req:  &chunkupload.Request{},
			want: chunkupload.HandlerSingle,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := factory.DetectKind(tc.req)
			if err != nil {
				t.Fatalf("DetectKind error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("DetectKind = %q, want %q", got, tc.want)
			}
		})
	}

	// Custom override restricts detection.
	override := factory.Clone()
	override.SetHandlers([]chunkupload.HandlerRegistration{chunkupload.DropZoneRegistration()})
	kind, err := override.DetectKind(&chunkupload.Request{
		Params: map[string]string{"chunk": "0", "chunks": "2"},
	})
	if err != nil || kind != chunkupload.HandlerSingle {
		t.Fatalf("override DetectKind = (%q, %v), want (%q, nil)", kind, err, chunkupload.HandlerSingle)
	}
}

func TestContentRangeEndToEndAndResponse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cs, _ := newTestStorage(t)

	payload := []byte("synthetic-content-range-payload-0123456789")
	chunks := [][]byte{payload[:15], payload[15:30], payload[30:]}

	var offset int64
	for i, part := range chunks {
		start := offset
		end := offset + int64(len(part)) - 1
		offset += int64(len(part))

		req := &chunkupload.Request{
			Headers: map[string]string{
				"Content-Range": fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)),
			},
			SessionID: "sess-synthetic-001",
			File:      chunkupload.NewBytesChunk("report.bin", "application/octet-stream", part),
		}
		recv, err := chunkupload.NewFileReceiver(req, cs)
		if err != nil {
			t.Fatalf("chunk %d NewFileReceiver: %v", i, err)
		}
		save, err := recv.Receive(ctx)
		if err != nil {
			t.Fatalf("chunk %d Receive: %v", i, err)
		}
		if i < len(chunks)-1 {
			if save.IsFinished() {
				t.Fatalf("chunk %d finished early", i)
			}
			if save.File() != nil {
				t.Fatalf("chunk %d File() should be nil while incomplete", i)
			}
		} else {
			if !save.IsFinished() {
				t.Fatal("final chunk did not finish")
			}
			// Matches PHP ContentRangeUploadHandler::getPercentageDone(): ceil(bytesEnd / bytesTotal * 100).
			// For 42 bytes (bytesEnd=41, bytesTotal=42), ceil(41/42*100) == 98.
			if save.PercentageDone() != 98 {
				t.Fatalf("final percentage = %d, want 98 (ceil(41/42*100))", save.PercentageDone())
			}
			resp := save.Response()
			if !resp.Status || resp.Done != 98 || len(resp.Files) != 1 || resp.Files[0].Size != int64(len(payload)) {
				t.Fatalf("unexpected Blueimp response: %+v", resp)
			}
			got, err := save.File().ReadAll(ctx, 1024)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("merged bytes = %q, want %q", got, payload)
			}
			if err := save.File().Remove(ctx); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		}
	}
}

func TestSequentialHandlersEndToEnd(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	payload := []byte("alpha-beta-gamma-delta-epsilon")
	parts := [][]byte{payload[:10], payload[10:20], payload[20:]}

	tests := []struct {
		name       string
		kind       chunkupload.HandlerKind
		makeParams func(i int) map[string]string
	}{
		{
			name: "plupload",
			kind: chunkupload.HandlerChunksInRequest,
			makeParams: func(i int) map[string]string {
				return map[string]string{
					"chunk":  fmt.Sprintf("%d", i),
					"chunks": fmt.Sprintf("%d", len(parts)),
				}
			},
		},
		{
			name: "simple-uploader",
			kind: chunkupload.HandlerChunksInRequestSimple,
			makeParams: func(i int) map[string]string {
				return map[string]string{
					"chunkNumber": fmt.Sprintf("%d", i+1),
					"totalChunks": fmt.Sprintf("%d", len(parts)),
				}
			},
		},
		{
			name: "ng-file-upload",
			kind: chunkupload.HandlerNgFileUpload,
			makeParams: func(i int) map[string]string {
				return map[string]string{
					"_chunkNumber":      fmt.Sprintf("%d", i),
					"_totalSize":        fmt.Sprintf("%d", len(payload)),
					"_chunkSize":        "10",
					"_currentChunkSize": fmt.Sprintf("%d", len(parts[i])),
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cs, _ := newTestStorage(t)
			for i, part := range parts {
				req := &chunkupload.Request{
					Params:    tc.makeParams(i),
					SessionID: "sess-seq-" + tc.name,
					File:      chunkupload.NewBytesChunk("data.txt", "text/plain", part),
				}
				recv, err := chunkupload.NewFileReceiver(req, cs)
				if err != nil {
					t.Fatalf("chunk %d receiver: %v", i, err)
				}
				if recv.Handler().Kind() != tc.kind {
					t.Fatalf("handler kind = %q, want %q", recv.Handler().Kind(), tc.kind)
				}
				save, err := recv.Receive(ctx)
				if err != nil {
					t.Fatalf("chunk %d receive: %v", i, err)
				}
				if i < len(parts)-1 {
					if save.IsFinished() {
						t.Fatalf("chunk %d finished early", i)
					}
				} else {
					if !save.IsFinished() {
						t.Fatal("final chunk did not finish")
					}
					got, err := save.File().ReadAll(ctx, 1024)
					if err != nil {
						t.Fatalf("ReadAll: %v", err)
					}
					if !bytes.Equal(got, payload) {
						t.Fatalf("assembled = %q, want %q", got, payload)
					}
				}
			}
		})
	}
}

func TestParallelHandlersOutOfOrderAndHasChunk(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Dropzone finishes on whichever chunk reaches 100% (even when chunk 1 arrives last).
	t.Run("dropzone out of order", func(t *testing.T) {
		t.Parallel()
		cs, _ := newTestStorage(t)
		parts := [][]byte{[]byte("PART-1|"), []byte("PART-2|"), []byte("PART-3")}
		order := []int{2, 0, 1} // 0-indexed: chunk 3, chunk 1, then chunk 2 finishes it!

		for step, idx := range order {
			req := &chunkupload.Request{
				Params: map[string]string{
					"dzuuid":            "dz-synthetic-99",
					"dzchunkindex":      fmt.Sprintf("%d", idx),
					"dztotalchunkcount": "3",
					"dztotalfilesize":   "20",
				},
				SessionID: "sess-dz",
				File:      chunkupload.NewBytesChunk("archive.bin", "application/octet-stream", parts[idx]),
			}
			recv, err := chunkupload.NewFileReceiver(req, cs)
			if err != nil {
				t.Fatalf("step %d receiver: %v", step, err)
			}
			save, err := recv.Receive(ctx)
			if err != nil {
				t.Fatalf("step %d receive: %v", step, err)
			}
			if step < len(order)-1 {
				if save.IsFinished() {
					t.Fatalf("step %d finished early", step)
				}
			} else {
				if !save.IsFinished() {
					t.Fatal("final arriving Dropzone chunk did not finish")
				}
				got, err := save.File().ReadAll(ctx, 1024)
				if err != nil {
					t.Fatalf("ReadAll: %v", err)
				}
				if string(got) != "PART-1|PART-2|PART-3" {
					t.Fatalf("merged = %q, want %q", string(got), "PART-1|PART-2|PART-3")
				}
			}
		}
	})

	// Flow.js and Resumable.js merge on the last chunk and support HasChunk probes.
	for _, tc := range []struct {
		name     string
		uuidKey  string
		numKey   string
		totalKey string
	}{
		{"flow-js", "flowIdentifier", "flowChunkNumber", "flowTotalChunks"},
		{"resumable-js", "resumableIdentifier", "resumableChunkNumber", "resumableTotalChunks"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cs, _ := newTestStorage(t)
			parts := [][]byte{[]byte("ONE-"), []byte("TWO-"), []byte("THREE")}
			// Upload 2, then 1, probe HasChunk for 1 and 3, then upload 3 (final).
			for _, num := range []int{2, 1} {
				req := &chunkupload.Request{
					Params: map[string]string{
						tc.uuidKey:  "id-" + tc.name,
						tc.numKey:   fmt.Sprintf("%d", num),
						tc.totalKey: "3",
					},
					SessionID: "sess-" + tc.name,
					File:      chunkupload.NewBytesChunk("video.mp4", "video/mp4", parts[num-1]),
				}
				recv, err := chunkupload.NewFileReceiver(req, cs)
				if err != nil {
					t.Fatalf("chunk %d receiver: %v", num, err)
				}
				save, err := recv.Receive(ctx)
				if err != nil {
					t.Fatalf("chunk %d receive: %v", num, err)
				}
				if save.IsFinished() {
					t.Fatalf("chunk %d finished early", num)
				}
			}

			exists1, err := chunkupload.HasChunk(ctx, &chunkupload.Request{
				Params: map[string]string{
					tc.uuidKey:  "id-" + tc.name,
					tc.numKey:   "1",
					tc.totalKey: "3",
				},
				SessionID: "sess-" + tc.name,
			}, "video.mp4", cs, nil)
			if err != nil || !exists1 {
				t.Fatalf("HasChunk(1) = (%v, %v), want (true, nil)", exists1, err)
			}

			exists3, err := chunkupload.HasChunk(ctx, &chunkupload.Request{
				Params: map[string]string{
					tc.uuidKey:  "id-" + tc.name,
					tc.numKey:   "3",
					tc.totalKey: "3",
				},
				SessionID: "sess-" + tc.name,
			}, "video.mp4", cs, nil)
			if err != nil || exists3 {
				t.Fatalf("HasChunk(3) = (%v, %v), want (false, nil)", exists3, err)
			}

			finalReq := &chunkupload.Request{
				Params: map[string]string{
					tc.uuidKey:  "id-" + tc.name,
					tc.numKey:   "3",
					tc.totalKey: "3",
				},
				SessionID: "sess-" + tc.name,
				File:      chunkupload.NewBytesChunk("video.mp4", "video/mp4", parts[2]),
			}
			recv, err := chunkupload.NewFileReceiver(finalReq, cs)
			if err != nil {
				t.Fatalf("final receiver: %v", err)
			}
			save, err := recv.Receive(ctx)
			if err != nil {
				t.Fatalf("final receive: %v", err)
			}
			if !save.IsFinished() || save.PercentageDone() != 100 {
				t.Fatalf("expected finished 100%%, got finished=%v pct=%d", save.IsFinished(), save.PercentageDone())
			}
			got, err := save.File().ReadAll(ctx, 1024)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if string(got) != "ONE-TWO-THREE" {
				t.Fatalf("merged = %q, want ONE-TWO-THREE", string(got))
			}
		})
	}
}

func TestSingleUploadFallbackAndMissingFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cs, _ := newTestStorage(t)

	// Missing file
	recvEmpty, err := chunkupload.NewFileReceiver(&chunkupload.Request{}, cs)
	if err != nil {
		t.Fatalf("NewFileReceiver empty: %v", err)
	}
	if recvEmpty.IsUploaded() {
		t.Fatal("expected IsUploaded() == false")
	}
	if _, err := recvEmpty.Receive(ctx); !errors.Is(err, chunkupload.ErrMissingFile) {
		t.Fatalf("Receive empty err = %v, want ErrMissingFile", err)
	}

	// Single upload pass-through
	req := &chunkupload.Request{
		File: chunkupload.NewBytesChunk("single.txt", "text/plain", []byte("whole-file")),
	}
	recv, err := chunkupload.NewFileReceiver(req, cs)
	if err != nil {
		t.Fatalf("NewFileReceiver single: %v", err)
	}
	save, err := recv.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive single: %v", err)
	}
	if !save.IsFinished() || save.Handler().Kind() != chunkupload.HandlerSingle || save.PercentageDone() != 100 {
		t.Fatalf("unexpected single save: finished=%v kind=%q pct=%d", save.IsFinished(), save.Handler().Kind(), save.PercentageDone())
	}
	got, err := save.File().ReadAll(ctx, 1024)
	if err != nil || string(got) != "whole-file" {
		t.Fatalf("single ReadAll = (%q, %v), want ('whole-file', nil)", got, err)
	}
}

func TestRequestFromHTTPMultipartAndQuery(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("resumableIdentifier", "http-id-1")
	_ = mw.WriteField("resumableTotalChunks", "2")
	fw, err := mw.CreateFormFile("file", "../evil/path/sample.txt")
	if err != nil {
		t.Fatalf("CreateFormFile: %v", err)
	}
	_, _ = io.WriteString(fw, "chunk-bytes")
	_ = mw.Close()

	httpReq := httptest.NewRequest(http.MethodPost, "/upload?resumableChunkNumber=1", &body)
	httpReq.Header.Set("Content-Type", mw.FormDataContentType())
	httpReq.Header.Set("User-Agent", "test-agent")
	httpReq.RemoteAddr = "192.0.2.10:12345"

	req, cleanup, err := chunkupload.RequestFromHTTP(httpReq, "file", chunkupload.DefaultLimits())
	if err != nil {
		t.Fatalf("RequestFromHTTP: %v", err)
	}
	defer cleanup()

	if req.Input("resumableChunkNumber", "") != "1" {
		t.Fatalf("missing query param: %v", req.Params)
	}
	if req.Input("resumableIdentifier", "") != "http-id-1" {
		t.Fatalf("missing form param: %v", req.Params)
	}
	if req.File == nil || req.File.OriginalName != "sample.txt" || req.File.Size != 11 {
		t.Fatalf("unexpected file: %+v", req.File)
	}
	if req.ClientIP != "192.0.2.10" {
		t.Fatalf("ClientIP = %q, want 192.0.2.10", req.ClientIP)
	}
}

func TestChunkNamingMatchesPHPConventions(t *testing.T) {
	t.Parallel()

	cfg := chunkupload.DefaultConfig()
	cfg.UseSessionForName = false
	cfg.UseBrowserInfoForName = false

	// Matches PHP FlowJSUploadHandlerTest::testValidChunkRequest:
	// md5("test") == "098f6bcd4621d373cade4e832627b4f6"
	req := &chunkupload.Request{
		Params: map[string]string{
			"flowIdentifier":  "test",
			"flowChunkNumber": "1",
			"flowTotalChunks": "2",
		},
	}
	h := chunkupload.NewFlowJSHandler(req, "test", cfg)
	if got := h.ChunkFileName(); got != "fjs-098f6bcd4621d373cade4e832627b4f6-test.1.part" {
		t.Fatalf("ChunkFileName = %q, want fjs-098f6bcd4621d373cade4e832627b4f6-test.1.part", got)
	}

	// Matches PHP FlowJSUploadHandlerTest::testChunkFileNameStripsUnsafeCharactersFromIdentifier
	reqUnsafe := &chunkupload.Request{
		Params: map[string]string{
			"flowIdentifier":  "abc\u00ADde\u200Df/../x",
			"flowChunkNumber": "1",
			"flowTotalChunks": "2",
		},
	}
	hUnsafe := chunkupload.NewFlowJSHandler(reqUnsafe, "test", cfg)
	if got := hUnsafe.ChunkFileName(); got != "fjs-098f6bcd4621d373cade4e832627b4f6-abcdef..x.1.part" {
		t.Fatalf("unsafe ChunkFileName = %q", got)
	}

	// Session fallback to browser when UseSessionForName=true and SessionID is empty.
	cfgSession := chunkupload.DefaultConfig()
	reqNoSession := &chunkupload.Request{
		ClientIP:  "192.0.2.5",
		UserAgent: "Agent/1.0",
		Params: map[string]string{
			"flowIdentifier":  "test",
			"flowChunkNumber": "1",
			"flowTotalChunks": "2",
		},
	}
	hNoSession := chunkupload.NewFlowJSHandler(reqNoSession, "test", cfgSession)
	keyNoSession := hNoSession.UploadKey()
	if err := chunkupload.ValidateStorageKey(keyNoSession); err != nil {
		t.Fatalf("invalid upload key: %v", err)
	}
}

func TestClearDeletesOnlyStalePartsAndPrunesEmptyParents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-4 * time.Hour)
	freshTime := now.Add(-10 * time.Minute)

	cs, baseDir := newTestStorage(t)
	cs.WithClock(func() time.Time { return now })

	chunksRoot := filepath.Join(baseDir, "chunks")
	writeAged := func(rel string, mod time.Time) {
		t.Helper()
		full := filepath.Join(chunksRoot, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(full, []byte("data"), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := os.Chtimes(full, mod, mod); err != nil {
			t.Fatalf("chtimes: %v", err)
		}
	}

	writeAged("dead/uploadone/expired.part", oldTime)
	writeAged("fres/huploadnow/recent.part", freshTime)
	writeAged("fres/huploadnow/recent.txt", freshTime)
	writeAged("stal/ekeepdir/expired.part", oldTime)
	writeAged("stal/ekeepdir/keep.txt", oldTime)
	if err := os.MkdirAll(filepath.Join(chunksRoot, "standalone-empty"), 0o700); err != nil {
		t.Fatalf("mkdir standalone: %v", err)
	}

	res, err := cs.Clear(ctx)
	if err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if res.Found != 2 || res.Deleted != 2 || len(res.Failed) != 0 {
		t.Fatalf("ClearResult = %+v, want Found=2 Deleted=2 Failed=0", res)
	}

	// Deleted expired.part and its now-empty parent dirs.
	if _, err := os.Stat(filepath.Join(chunksRoot, "dead")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dead/ to be pruned, stat err=%v", err)
	}
	// Non-.part file kept, so stal/ekeepdir remains.
	if _, err := os.Stat(filepath.Join(chunksRoot, "stal/ekeepdir/keep.txt")); err != nil {
		t.Fatalf("keep.txt should remain: %v", err)
	}
	if _, err := os.Stat(filepath.Join(chunksRoot, "stal/ekeepdir/expired.part")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expired.part should be deleted, err=%v", err)
	}
	// Fresh .part remains.
	if _, err := os.Stat(filepath.Join(chunksRoot, "fres/huploadnow/recent.part")); err != nil {
		t.Fatalf("recent.part should remain: %v", err)
	}
	// Standalone empty dir without deleted parts remains untouched (matches PHP ClearChunksCommandTest).
	if _, err := os.Stat(filepath.Join(chunksRoot, "standalone-empty")); err != nil {
		t.Fatalf("standalone-empty should remain: %v", err)
	}
}
