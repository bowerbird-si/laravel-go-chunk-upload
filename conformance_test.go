package chunkupload_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

func phpHandlerNameToKind(name string) (chunkupload.HandlerKind, bool) {
	switch name {
	case "ContentRangeUploadHandler":
		return chunkupload.HandlerContentRange, true
	case "ChunksInRequestUploadHandler":
		return chunkupload.HandlerChunksInRequest, true
	case "FlowJSUploadHandler":
		return chunkupload.HandlerFlowJS, true
	case "ResumableJSUploadHandler":
		return chunkupload.HandlerResumableJS, true
	case "DropZoneUploadHandler":
		return chunkupload.HandlerDropZone, true
	case "ChunksInRequestSimpleUploadHandler":
		return chunkupload.HandlerChunksInRequestSimple, true
	case "NgFileUploadHandler":
		return chunkupload.HandlerNgFileUpload, true
	case "SingleUploadHandler":
		return chunkupload.HandlerSingle, true
	default:
		return "", false
	}
}

func readFixtureJSON(t *testing.T, name string, dst any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "conformance", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		t.Fatalf("unmarshal fixture %s: %v", name, err)
	}
}

func TestCoreConfigDefaultsMatchPHPFixtures(t *testing.T) {
	t.Parallel()

	var fixture struct {
		Schema int `json:"schema"`
		Cases  []struct {
			ID       string   `json:"id"`
			Path     string   `json:"path"`
			Default  any      `json:"default"`
			Handlers []string `json:"handlers"`
		} `json:"cases"`
	}
	readFixtureJSON(t, "config-defaults.json", &fixture)

	cfg := chunkupload.DefaultConfig()
	factory := chunkupload.DefaultHandlerFactory()

	checked := 0
	for _, tc := range fixture.Cases {
		switch tc.ID {
		case "config-storage-chunks":
			if cfg.ChunksDir != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, cfg.ChunksDir, tc.Default)
			}
			checked++
		case "config-storage-disk":
			if cfg.DiskName != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, cfg.DiskName, tc.Default)
			}
			checked++
		case "config-clear-timestamp":
			if cfg.ClearTimestamp != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, cfg.ClearTimestamp, tc.Default)
			}
			checked++
		case "config-clear-schedule-enabled":
			if cfg.ScheduleEnabled != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, cfg.ScheduleEnabled, tc.Default)
			}
			checked++
		case "config-clear-schedule-cron":
			if cfg.ScheduleCron != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, cfg.ScheduleCron, tc.Default)
			}
			checked++
		case "config-chunk-name-use-session":
			if cfg.UseSessionForName != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, cfg.UseSessionForName, tc.Default)
			}
			checked++
		case "config-chunk-name-use-browser":
			if cfg.UseBrowserInfoForName != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, cfg.UseBrowserInfoForName, tc.Default)
			}
			checked++
		case "config-logging-enabled":
			if cfg.LoggingEnabled != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, cfg.LoggingEnabled, tc.Default)
			}
			checked++
		case "config-handlers-custom", "config-handlers-override":
			// Verified in adapter defaults; empty slice in PHP fixture.
			arr, ok := tc.Default.([]any)
			if !ok || len(arr) != 0 {
				t.Errorf("%s: unexpected PHP default %#v", tc.ID, tc.Default)
			}
			checked++
		case "factory-default-handler-order":
			got := factory.Handlers()
			if len(got) != len(tc.Handlers) {
				t.Fatalf("%s: got %d handlers, want %d", tc.ID, len(got), len(tc.Handlers))
			}
			for i, name := range tc.Handlers {
				wantKind, ok := phpHandlerNameToKind(name)
				if !ok {
					t.Fatalf("unknown PHP handler %q", name)
				}
				if got[i] != wantKind {
					t.Errorf("%s[%d]: got %q, want %q", tc.ID, i, got[i], wantKind)
				}
			}
			checked++
		case "command-clear-signature":
			// Verified in laravelchunkupload/conformance_test.go.
			checked++
		default:
			t.Errorf("unhandled config-defaults fixture case %q", tc.ID)
		}
	}
	if checked != len(fixture.Cases) {
		t.Fatalf("checked %d cases, want %d", checked, len(fixture.Cases))
	}
}

func TestHandlerDetectionMatchesPHPFixtures(t *testing.T) {
	t.Parallel()

	var fixture struct {
		Schema int `json:"schema"`
		Cases  []struct {
			ID      string  `json:"id"`
			Handler *string `json:"handler"`
			Error   *struct {
				Class   string `json:"class"`
				Message string `json:"message"`
				Code    int    `json:"code"`
			} `json:"error"`
		} `json:"cases"`
	}
	readFixtureJSON(t, "handler-detection.json", &fixture)

	type detectInput struct {
		headers  map[string]string
		params   map[string]string
		fallback string
		override []string
	}
	overflowHeader := "bytes 0-100/1" + strings.Repeat("0", 309)
	inputs := map[string]detectInput{
		"detect-single-empty-request":                    {},
		"detect-content-range-valid":                     {headers: map[string]string{"Content-Range": "bytes 0-99/1000"}},
		"detect-content-range-invalid-format-falls-back": {headers: map[string]string{"Content-Range": "bytes ss-ss"}},
		"detect-content-range-overflow-error":            {headers: map[string]string{"Content-Range": overflowHeader}},
		"detect-plupload-chunks-in-request":              {params: map[string]string{"chunk": "0", "chunks": "4"}},
		"detect-plupload-missing-chunks-falls-back":      {params: map[string]string{"chunk": "0"}},
		"detect-flowjs-form":                             {params: map[string]string{"flowChunkNumber": "1", "flowTotalChunks": "3", "flowIdentifier": "flow-id-1"}},
		"detect-flowjs-partial-falls-back":               {params: map[string]string{"flowIdentifier": "flow-id-1"}},
		"detect-resumablejs-form":                        {params: map[string]string{"resumableChunkNumber": "1", "resumableTotalChunks": "5", "resumableIdentifier": "res-id-1"}},
		"detect-resumablejs-query":                       {params: map[string]string{"resumableChunkNumber": "2", "resumableTotalChunks": "5", "resumableIdentifier": "res-id-2"}},
		"detect-dropzone-valid":                          {params: map[string]string{"dzuuid": "dz-uuid-1", "dzchunkindex": "0", "dztotalchunkcount": "3"}},
		"detect-dropzone-partial-falls-back":             {params: map[string]string{"dzuuid": "dz-uuid-1", "dzchunkindex": "0"}},
		"detect-simple-uploader":                         {params: map[string]string{"chunkNumber": "1", "totalChunks": "3"}},
		"detect-ng-file-upload-valid":                    {params: map[string]string{"_chunkNumber": "0", "_totalSize": "5000", "_chunkSize": "500", "_currentChunkSize": "500"}},
		"detect-ng-file-upload-non-digit-falls-back":     {params: map[string]string{"_chunkNumber": "xx", "_totalSize": "xx", "_chunkSize": "xx", "_currentChunkSize": "xx"}},
		"detect-ng-file-upload-current-exceeds-chunk-size-error": {
			params: map[string]string{"_chunkNumber": "0", "_totalSize": "5000", "_chunkSize": "500", "_currentChunkSize": "600"},
		},
		"detect-ng-file-upload-negative-chunk-number-error": {
			params: map[string]string{"_chunkNumber": "-1", "_totalSize": "5000", "_chunkSize": "500", "_currentChunkSize": "500"},
		},
		"detect-priority-content-range-over-plupload": {
			headers: map[string]string{"Content-Range": "bytes 0-99/1000"},
			params:  map[string]string{"chunk": "0", "chunks": "4"},
		},
		"detect-priority-plupload-over-flowjs": {
			params: map[string]string{"chunk": "0", "chunks": "4", "flowChunkNumber": "1", "flowTotalChunks": "3", "flowIdentifier": "f1"},
		},
		"detect-priority-flowjs-over-resumablejs": {
			params: map[string]string{"flowChunkNumber": "1", "flowTotalChunks": "3", "flowIdentifier": "f1", "resumableChunkNumber": "1", "resumableTotalChunks": "3", "resumableIdentifier": "r1"},
		},
		"detect-priority-resumablejs-over-dropzone": {
			params: map[string]string{"resumableChunkNumber": "1", "resumableTotalChunks": "3", "resumableIdentifier": "r1", "dzuuid": "dz1", "dzchunkindex": "0", "dztotalchunkcount": "3"},
		},
		"detect-priority-dropzone-over-simple": {
			params: map[string]string{"dzuuid": "dz1", "dzchunkindex": "0", "dztotalchunkcount": "3", "chunkNumber": "1", "totalChunks": "3"},
		},
		"detect-priority-simple-over-ng": {
			params: map[string]string{"chunkNumber": "1", "totalChunks": "3", "_chunkNumber": "0", "_totalSize": "5000", "_chunkSize": "500", "_currentChunkSize": "500"},
		},
		"detect-custom-fallback": {
			fallback: "ContentRangeUploadHandler",
		},
		"detect-override-handlers": {
			headers:  map[string]string{"Content-Range": "bytes 0-99/1000"},
			params:   map[string]string{"dzuuid": "dz1", "dzchunkindex": "0", "dztotalchunkcount": "3"},
			override: []string{"DropZoneUploadHandler"},
		},
	}

	for _, tc := range fixture.Cases {
		in, ok := inputs[tc.ID]
		if !ok {
			t.Fatalf("missing input definition for fixture %q", tc.ID)
		}
		factory := chunkupload.DefaultHandlerFactory()
		if len(in.override) > 0 {
			var regs []chunkupload.HandlerRegistration
			for _, name := range in.override {
				k, ok := phpHandlerNameToKind(name)
				if !ok {
					t.Fatalf("unknown override handler %q", name)
				}
				reg, _ := chunkupload.RegistrationByKind(k)
				regs = append(regs, reg)
			}
			factory.SetHandlers(regs)
		}
		if in.fallback != "" {
			k, ok := phpHandlerNameToKind(in.fallback)
			if !ok {
				t.Fatalf("unknown fallback handler %q", in.fallback)
			}
			reg, _ := chunkupload.RegistrationByKind(k)
			factory.SetFallback(reg)
		}

		req := &chunkupload.Request{Headers: in.headers, Params: in.params}
		gotKind, err := factory.DetectKind(req)

		if tc.Error != nil {
			if err == nil {
				t.Errorf("%s: expected error %s, got handler %q", tc.ID, tc.Error.Class, gotKind)
				continue
			}
			switch tc.Error.Class {
			case "ContentRangeValueToLargeException":
				if !errors.Is(err, chunkupload.ErrContentRangeTooLarge) {
					t.Errorf("%s: got err %v, want ErrContentRangeTooLarge", tc.ID, err)
				}
			case "ChunkInvalidValueException":
				if !errors.Is(err, chunkupload.ErrInvalidChunkParams) {
					t.Errorf("%s: got err %v, want ErrInvalidChunkParams", tc.ID, err)
				}
			default:
				t.Errorf("%s: unhandled PHP error class %q", tc.ID, tc.Error.Class)
			}
			continue
		}

		if err != nil {
			t.Errorf("%s: unexpected error: %v", tc.ID, err)
			continue
		}
		if tc.Handler == nil {
			t.Fatalf("%s: fixture has neither handler nor error", tc.ID)
		}
		wantKind, ok := phpHandlerNameToKind(*tc.Handler)
		if !ok {
			t.Fatalf("%s: unknown PHP handler %q", tc.ID, *tc.Handler)
		}
		if gotKind != wantKind {
			t.Errorf("%s: got %q, want %q", tc.ID, gotKind, wantKind)
		}
	}
}

func TestHandlerBehaviorMatchesPHPFixtures(t *testing.T) {
	t.Parallel()

	var fixture struct {
		Schema int `json:"schema"`
		Cases  []struct {
			ID                            string  `json:"id"`
			Handler                       string  `json:"handler"`
			IsFirstChunk                  bool    `json:"is_first_chunk"`
			IsLastChunk                   bool    `json:"is_last_chunk"`
			IsChunkedUpload               bool    `json:"is_chunked_upload"`
			PercentageDone                int     `json:"percentage_done"`
			RequiresFinalChunkOnLastChunk bool    `json:"requires_final_chunk_on_last_chunk"`
			ChunkFileName                 *string `json:"chunk_file_name"`
			BytesStart                    *int64  `json:"bytes_start"`
			BytesEnd                      *int64  `json:"bytes_end"`
			BytesTotal                    *int64  `json:"bytes_total"`
			CurrentChunk                  *int    `json:"current_chunk"`
			TotalChunks                   *int    `json:"total_chunks"`
		} `json:"cases"`
	}
	readFixtureJSON(t, "handler-behavior.json", &fixture)

	type behaviorInput struct {
		filename   string
		headers    map[string]string
		params     map[string]string
		remoteAddr string
		useSession bool
		useBrowser bool
		sessionID  string
	}
	inputs := map[string]behaviorInput{
		"content-range-first-chunk":                     {filename: "sample.bin", headers: map[string]string{"Content-Range": "bytes 0-100/1200"}},
		"content-range-middle-chunk":                    {filename: "sample.bin", headers: map[string]string{"Content-Range": "bytes 101-599/1200"}},
		"content-range-last-chunk":                      {filename: "sample.bin", headers: map[string]string{"Content-Range": "bytes 1100-1199/1200"}},
		"content-range-large-32bit-boundary":            {filename: "sample.bin", headers: map[string]string{"Content-Range": "bytes 100-100/2147483648"}},
		"content-range-missing-header":                  {filename: "sample.bin"},
		"plupload-first-chunk":                          {filename: "sample.bin", params: map[string]string{"chunk": "0", "chunks": "5"}},
		"plupload-middle-chunk":                         {filename: "sample.bin", params: map[string]string{"chunk": "2", "chunks": "5"}},
		"plupload-last-chunk":                           {filename: "sample.bin", params: map[string]string{"chunk": "4", "chunks": "5"}},
		"plupload-single-chunk-not-chunked":             {filename: "sample.bin", params: map[string]string{"chunk": "0", "chunks": "1"}},
		"simple-uploader-first-chunk":                   {filename: "sample.bin", params: map[string]string{"chunkNumber": "1", "totalChunks": "4"}},
		"simple-uploader-last-chunk":                    {filename: "sample.bin", params: map[string]string{"chunkNumber": "4", "totalChunks": "4"}},
		"dropzone-first-chunk":                          {filename: "test", params: map[string]string{"dzuuid": "dz-test-uuid", "dzchunkindex": "0", "dztotalchunkcount": "3"}},
		"dropzone-last-chunk":                           {filename: "test", params: map[string]string{"dzuuid": "dz-test-uuid", "dzchunkindex": "2", "dztotalchunkcount": "3"}},
		"dropzone-without-data":                         {filename: "test"},
		"resumablejs-first-chunk":                       {filename: "test", params: map[string]string{"resumableIdentifier": "res-id-1", "resumableChunkNumber": "1", "resumableTotalChunks": "3"}},
		"resumablejs-last-chunk":                        {filename: "test", params: map[string]string{"resumableIdentifier": "res-id-1", "resumableChunkNumber": "3", "resumableTotalChunks": "3"}},
		"flowjs-first-chunk":                            {filename: "test", params: map[string]string{"flowIdentifier": "test", "flowChunkNumber": "1", "flowTotalChunks": "2"}},
		"flowjs-last-chunk":                             {filename: "test", params: map[string]string{"flowIdentifier": "test", "flowChunkNumber": "2", "flowTotalChunks": "2"}},
		"flowjs-identifier-sanitization-and-truncation": {filename: "test", params: map[string]string{"flowIdentifier": "abc\u00ADde\u200Df/../x", "flowChunkNumber": "1", "flowTotalChunks": "2"}},
		"flowjs-browser-name-scoping": {
			filename: "test", headers: map[string]string{"User-Agent": "ExampleBrowser/1.0"}, remoteAddr: "192.0.2.10",
			useSession: false, useBrowser: true,
			params: map[string]string{"flowIdentifier": "test", "flowChunkNumber": "1", "flowTotalChunks": "2"},
		},
		"flowjs-session-fallback-to-browser": {
			filename: "test", headers: map[string]string{"User-Agent": "ExampleBrowser/1.0"}, remoteAddr: "192.0.2.10",
			useSession: true, useBrowser: false, sessionID: "",
			params: map[string]string{"flowIdentifier": "test", "flowChunkNumber": "1", "flowTotalChunks": "2"},
		},
		"flowjs-session-active-scoping": {
			filename: "test", headers: map[string]string{"User-Agent": "ExampleBrowser/1.0"}, remoteAddr: "192.0.2.10",
			useSession: true, useBrowser: false, sessionID: "sess-synthetic-0001",
			params: map[string]string{"flowIdentifier": "test", "flowChunkNumber": "1", "flowTotalChunks": "2"},
		},
		"ng-file-upload-first-chunk":   {filename: "sample.bin", params: map[string]string{"_chunkNumber": "0", "_totalSize": "5000", "_chunkSize": "500", "_currentChunkSize": "500"}},
		"ng-file-upload-middle-chunk":  {filename: "sample.bin", params: map[string]string{"_chunkNumber": "1", "_totalSize": "5000", "_chunkSize": "500", "_currentChunkSize": "500"}},
		"ng-file-upload-last-chunk":    {filename: "sample.bin", params: map[string]string{"_chunkNumber": "9", "_totalSize": "5000", "_chunkSize": "500", "_currentChunkSize": "500"}},
		"ng-file-upload-without-chunk": {filename: "sample.bin"},
		"single-upload-defaults":       {filename: "sample.bin"},
	}

	var fallbackKey, browserKey, activeSessionKey string
	for _, tc := range fixture.Cases {
		in, ok := inputs[tc.ID]
		if !ok {
			t.Fatalf("missing behavior input for %q", tc.ID)
		}
		cfg := chunkupload.DefaultConfig()
		cfg.UseSessionForName = in.useSession
		cfg.UseBrowserInfoForName = in.useBrowser

		req := &chunkupload.Request{
			Headers:   in.headers,
			Params:    in.params,
			ClientIP:  in.remoteAddr,
			SessionID: in.sessionID,
		}

		kind, ok := phpHandlerNameToKind(tc.Handler)
		if !ok {
			t.Fatalf("unknown PHP handler %q", tc.Handler)
		}
		reg, ok := chunkupload.RegistrationByKind(kind)
		if !ok {
			t.Fatalf("missing registration for %q", kind)
		}
		h, err := reg.New(req, in.filename, cfg)
		if err != nil {
			t.Fatalf("%s: New handler error: %v", tc.ID, err)
		}

		if h.IsFirstChunk() != tc.IsFirstChunk {
			t.Errorf("%s: IsFirstChunk=%v, want %v", tc.ID, h.IsFirstChunk(), tc.IsFirstChunk)
		}
		if h.IsLastChunk() != tc.IsLastChunk {
			t.Errorf("%s: IsLastChunk=%v, want %v", tc.ID, h.IsLastChunk(), tc.IsLastChunk)
		}
		if h.IsChunkedUpload() != tc.IsChunkedUpload {
			t.Errorf("%s: IsChunkedUpload=%v, want %v", tc.ID, h.IsChunkedUpload(), tc.IsChunkedUpload)
		}
		if h.PercentageDone() != tc.PercentageDone {
			t.Errorf("%s: PercentageDone=%d, want %d", tc.ID, h.PercentageDone(), tc.PercentageDone)
		}
		if h.RequiresFinalChunkOnLastChunk() != tc.RequiresFinalChunkOnLastChunk {
			t.Errorf("%s: RequiresFinalChunkOnLastChunk=%v, want %v", tc.ID, h.RequiresFinalChunkOnLastChunk(), tc.RequiresFinalChunkOnLastChunk)
		}

		if tc.ChunkFileName == nil {
			if h.ChunkFileName() != "" {
				t.Errorf("%s: ChunkFileName=%q, want empty", tc.ID, h.ChunkFileName())
			}
		} else {
			if h.ChunkFileName() != *tc.ChunkFileName {
				t.Errorf("%s: ChunkFileName=%q, want %q", tc.ID, h.ChunkFileName(), *tc.ChunkFileName)
			}
			// Storage key must always be a valid 64-hex SHA-256 digest (security divergence).
			if err := chunkupload.ValidateStorageKey(h.UploadKey()); err != nil {
				t.Errorf("%s: invalid UploadKey %q: %v", tc.ID, h.UploadKey(), err)
			}
		}

		if tc.BytesStart != nil {
			cr, _ := h.ContentRange()
			if cr.Start != *tc.BytesStart || cr.End != *tc.BytesEnd || cr.Total != *tc.BytesTotal {
				t.Errorf("%s: ContentRange=%+v, want %d-%d/%d", tc.ID, cr, *tc.BytesStart, *tc.BytesEnd, *tc.BytesTotal)
			}
		}
		if tc.CurrentChunk != nil && h.ChunkIndex() != *tc.CurrentChunk {
			t.Errorf("%s: ChunkIndex=%d, want %d", tc.ID, h.ChunkIndex(), *tc.CurrentChunk)
		}
		if tc.TotalChunks != nil && h.TotalChunks() != *tc.TotalChunks {
			t.Errorf("%s: TotalChunks=%d, want %d", tc.ID, h.TotalChunks(), *tc.TotalChunks)
		}

		switch tc.ID {
		case "flowjs-browser-name-scoping":
			browserKey = h.UploadKey()
		case "flowjs-session-fallback-to-browser":
			fallbackKey = h.UploadKey()
		case "flowjs-session-active-scoping":
			activeSessionKey = h.UploadKey()
		}
	}

	if browserKey == "" || browserKey != fallbackKey {
		t.Errorf("session fallback storage key (%q) must equal browser storage key (%q)", fallbackKey, browserKey)
	}
	if activeSessionKey == "" || activeSessionKey == browserKey {
		t.Errorf("active session storage key (%q) must differ from browser storage key (%q)", activeSessionKey, browserKey)
	}
}

func TestSaveFlowsMatchPHPFixtures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var fixture struct {
		Schema int `json:"schema"`
		Cases  []struct {
			ID                   string `json:"id"`
			IsUploaded           *bool  `json:"is_uploaded"`
			ReceiveReturnedFalse *bool  `json:"receive_returned_false"`
			FinalContent         string `json:"final_content"`
			Steps                []struct {
				Handler            string `json:"handler"`
				IsFinished         bool   `json:"is_finished"`
				IsValid            bool   `json:"is_valid"`
				PercentageDone     int    `json:"percentage_done"`
				ClientOriginalName string `json:"client_original_name"`
				FinalSize          int64  `json:"final_size"`
			} `json:"steps"`
		} `json:"cases"`
	}
	readFixtureJSON(t, "save-flows.json", &fixture)

	type stepInput struct {
		headers map[string]string
		params  map[string]string
		body    string
	}
	type flowInput struct {
		missingFile bool
		filename    string
		steps       []stepInput
	}
	resumable10Steps := func() []stepInput {
		order := []int{2, 9, 1, 4, 3, 8, 5, 7, 6, 10}
		out := make([]stepInput, len(order))
		for i, n := range order {
			out[i] = stepInput{
				params: map[string]string{
					"resumableIdentifier":  "res-10",
					"resumableChunkNumber": fmt.Sprintf("%d", n),
					"resumableTotalChunks": "10",
				},
				body: fmt.Sprintf("[%d]", n),
			}
		}
		return out
	}

	inputs := map[string]flowInput{
		"save-missing-file": {missingFile: true},
		"save-single-upload": {
			filename: "single.txt",
			steps:    []stepInput{{body: "hello single upload"}},
		},
		"save-content-range-sequential": {
			filename: "range.txt",
			steps: []stepInput{
				{headers: map[string]string{"Content-Range": "bytes 0-4/15"}, body: "AAAAA"},
				{headers: map[string]string{"Content-Range": "bytes 5-9/15"}, body: "BBBBB"},
				{headers: map[string]string{"Content-Range": "bytes 10-14/15"}, body: "CCCCC"},
			},
		},
		"save-plupload-sequential-with-restart": {
			filename: "plupload.txt",
			steps: []stepInput{
				{params: map[string]string{"chunk": "0", "chunks": "2"}, body: "STALE"},
				{params: map[string]string{"chunk": "0", "chunks": "2"}, body: "FIRST-"},
				{params: map[string]string{"chunk": "1", "chunks": "2"}, body: "SECOND"},
			},
		},
		"save-simple-uploader-sequential": {
			filename: "simple.txt",
			steps: []stepInput{
				{params: map[string]string{"chunkNumber": "1", "totalChunks": "3"}, body: "one-"},
				{params: map[string]string{"chunkNumber": "2", "totalChunks": "3"}, body: "two-"},
				{params: map[string]string{"chunkNumber": "3", "totalChunks": "3"}, body: "three"},
			},
		},
		"save-ng-file-upload-sequential": {
			filename: "ng.txt",
			steps: []stepInput{
				{params: map[string]string{"_chunkNumber": "0", "_totalSize": "10", "_chunkSize": "4", "_currentChunkSize": "4"}, body: "1234"},
				{params: map[string]string{"_chunkNumber": "1", "_totalSize": "10", "_chunkSize": "4", "_currentChunkSize": "4"}, body: "5678"},
				{params: map[string]string{"_chunkNumber": "2", "_totalSize": "10", "_chunkSize": "4", "_currentChunkSize": "2"}, body: "90"},
			},
		},
		"save-dropzone-parallel-out-of-order": {
			filename: "dz.txt",
			steps: []stepInput{
				{params: map[string]string{"dzuuid": "dz-ooo-1", "dzchunkindex": "2", "dztotalchunkcount": "3"}, body: "-THREE"},
				{params: map[string]string{"dzuuid": "dz-ooo-1", "dzchunkindex": "0", "dztotalchunkcount": "3"}, body: "ONE-"},
				{params: map[string]string{"dzuuid": "dz-ooo-1", "dzchunkindex": "1", "dztotalchunkcount": "3"}, body: "TWO"},
			},
		},
		"save-resumablejs-parallel-ten-chunks-natural-sort": {
			filename: "res10.txt",
			steps:    resumable10Steps(),
		},
		"save-flowjs-parallel": {
			filename: "flow.txt",
			steps: []stepInput{
				{params: map[string]string{"flowIdentifier": "flow-par-1", "flowChunkNumber": "2", "flowTotalChunks": "3"}, body: "-MID-"},
				{params: map[string]string{"flowIdentifier": "flow-par-1", "flowChunkNumber": "1", "flowTotalChunks": "3"}, body: "START"},
				{params: map[string]string{"flowIdentifier": "flow-par-1", "flowChunkNumber": "3", "flowTotalChunks": "3"}, body: "END"},
			},
		},
	}

	for _, tc := range fixture.Cases {
		t.Run(tc.ID, func(t *testing.T) {
			t.Parallel()
			in, ok := inputs[tc.ID]
			if !ok {
				t.Fatalf("missing save-flow input for %q", tc.ID)
			}
			cs, _ := newTestStorage(t)

			if in.missingFile {
				if tc.ReceiveReturnedFalse == nil || !*tc.ReceiveReturnedFalse {
					t.Fatalf("expected fixture receive_returned_false=true, got %v", tc.ReceiveReturnedFalse)
				}
				recv, err := chunkupload.NewFileReceiver(&chunkupload.Request{}, cs)
				if err != nil {
					t.Fatalf("NewFileReceiver: %v", err)
				}
				if recv.IsUploaded() != *tc.IsUploaded {
					t.Fatalf("IsUploaded=%v, want %v", recv.IsUploaded(), *tc.IsUploaded)
				}
				_, err = recv.Receive(ctx)
				if !errors.Is(err, chunkupload.ErrMissingFile) {
					t.Fatalf("Receive err=%v, want ErrMissingFile", err)
				}
				return
			}

			if len(in.steps) != len(tc.Steps) {
				t.Fatalf("step count mismatch: %d vs %d", len(in.steps), len(tc.Steps))
			}
			var finalBytes []byte
			for i, step := range in.steps {
				want := tc.Steps[i]
				req := &chunkupload.Request{
					Headers:   step.headers,
					Params:    step.params,
					SessionID: "sess-conformance",
					File:      chunkupload.NewBytesChunk(in.filename, "text/plain", []byte(step.body)),
				}
				recv, err := chunkupload.NewFileReceiver(req, cs)
				if err != nil {
					t.Fatalf("step %d NewFileReceiver: %v", i, err)
				}
				save, err := recv.Receive(ctx)
				if err != nil {
					t.Fatalf("step %d Receive: %v", i, err)
				}

				wantKind, _ := phpHandlerNameToKind(want.Handler)
				if save.Handler().Kind() != wantKind {
					t.Errorf("step %d handler=%q, want %q", i, save.Handler().Kind(), wantKind)
				}
				if save.IsFinished() != want.IsFinished {
					t.Errorf("step %d isFinished=%v, want %v", i, save.IsFinished(), want.IsFinished)
				}
				if save.IsValid() != want.IsValid {
					t.Errorf("step %d isValid=%v, want %v", i, save.IsValid(), want.IsValid)
				}
				if save.PercentageDone() != want.PercentageDone {
					t.Errorf("step %d percentage=%d, want %d", i, save.PercentageDone(), want.PercentageDone)
				}
				if want.IsFinished {
					f := save.File()
					if f == nil {
						t.Fatalf("step %d finished without SavedFile", i)
					}
					if f.ClientOriginalName() != want.ClientOriginalName {
						t.Errorf("step %d name=%q, want %q", i, f.ClientOriginalName(), want.ClientOriginalName)
					}
					if f.Size() != want.FinalSize {
						t.Errorf("step %d size=%d, want %d", i, f.Size(), want.FinalSize)
					}
					data, err := f.ReadAll(ctx, 1<<20)
					if err != nil {
						t.Fatalf("step %d ReadAll: %v", i, err)
					}
					finalBytes = data
				}
			}
			if string(finalBytes) != tc.FinalContent {
				t.Errorf("final content=%q, want %q", string(finalBytes), tc.FinalContent)
			}
		})
	}
}

func TestStorageAndClearMatchPHPFixtures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var fixture struct {
		Schema int `json:"schema"`
		Cases  []struct {
			ID             string   `json:"id"`
			FileID         string   `json:"file_id"`
			Directory      string   `json:"directory"`
			MergedFilePath string   `json:"merged_file_path"`
			Output         string   `json:"output"`
			RemainingTree  []string `json:"remaining_tree"`
		} `json:"cases"`
	}
	readFixtureJSON(t, "storage-and-clear.json", &fixture)

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	type entrySpec struct {
		path string
		age  time.Duration
		dir  bool
	}
	clearInputs := map[string][]entrySpec{
		"clear-no-old-files": {
			{path: "chunks/fres/upload/recent.part", age: 60 * time.Second},
		},
		"clear-single-old-file": {
			{path: "chunks/dead/upload/expired.part", age: 14400 * time.Second},
		},
		"clear-mixed-tree-preserves-non-part-and-unrelated-empty-dirs": {
			{path: "chunks/dead/uploadone/expired.part", age: 14400 * time.Second},
			{path: "chunks/fres/huploadnow/recent.part", age: 0},
			{path: "chunks/fres/huploadnow/recent.txt", age: 0},
			{path: "chunks/manual-empty/inner-empty/", dir: true},
			{path: "chunks/stal/ekeepdir/expired.part", age: 14400 * time.Second},
			{path: "chunks/stal/ekeepdir/keep.txt", age: 14400 * time.Second},
			{path: "chunks/standalone-empty/", dir: true},
		},
	}

	for _, tc := range fixture.Cases {
		if tc.FileID != "" {
			// Deliberate security divergence: Go hashes file IDs into 4/32/28 hex segments
			// rather than embedding raw client strings into directory names.
			key := chunkupload.DeriveStorageKey("dz", "sample.bin", &chunkupload.Request{}, chunkupload.DefaultConfig(), tc.FileID)
			layout, err := chunkupload.NewStorageLayout("chunks")
			if err != nil {
				t.Fatalf("NewStorageLayout: %v", err)
			}
			segs, err := layout.SegmentsForKey(key)
			if err != nil {
				t.Fatalf("SegmentsForKey: %v", err)
			}
			if len(segs) != 3 || len(segs[0]) != 4 || len(segs[1]) != 32 || len(segs[2]) != 28 {
				t.Errorf("%s: unexpected hex shard segments: %v", tc.ID, segs)
			}
			continue
		}

		entries, ok := clearInputs[tc.ID]
		if !ok {
			t.Fatalf("missing clear input for fixture %q", tc.ID)
		}
		cs, baseDir := newTestStorage(t)
		cs.WithClock(func() time.Time { return now })

		for _, e := range entries {
			full := filepath.Join(baseDir, filepath.FromSlash(strings.TrimSuffix(e.path, "/")))
			if e.dir {
				if err := os.MkdirAll(full, 0o700); err != nil {
					t.Fatalf("mkdir %s: %v", full, err)
				}
				continue
			}
			if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
				t.Fatalf("mkdir parent: %v", err)
			}
			if err := os.WriteFile(full, []byte("synthetic"), 0o600); err != nil {
				t.Fatalf("write %s: %v", full, err)
			}
			mod := now.Add(-e.age)
			if err := os.Chtimes(full, mod, mod); err != nil {
				t.Fatalf("chtimes: %v", err)
			}
		}

		if _, err := cs.Clear(ctx); err != nil {
			t.Fatalf("%s: Clear error: %v", tc.ID, err)
		}
		gotTree := collectTree(t, baseDir)
		if len(gotTree) != len(tc.RemainingTree) {
			t.Fatalf("%s: tree mismatch:\ngot:  %v\nwant: %v", tc.ID, gotTree, tc.RemainingTree)
		}
		for i := range gotTree {
			if gotTree[i] != tc.RemainingTree[i] {
				t.Errorf("%s: tree[%d]=%q, want %q", tc.ID, i, gotTree[i], tc.RemainingTree[i])
			}
		}
	}
}

func collectTree(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	var walk func(dir, prefix string)
	walk = func(dir, prefix string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir %s: %v", dir, err)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, e := range entries {
			rel := e.Name()
			if prefix != "" {
				rel = prefix + "/" + rel
			}
			if e.IsDir() {
				out = append(out, rel+"/")
				walk(filepath.Join(dir, e.Name()), rel)
			} else {
				out = append(out, rel)
			}
		}
	}
	walk(root, "")
	return out
}
