package chunkupload_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

func FuzzParseContentRange(f *testing.F) {
	seeds := []string{
		"",
		"bytes 0-100/1200",
		"bytes 1100-1199/1200",
		"bytes 0-0/1",
		"bytes 100-50/1200",
		"bytes 0-1200/1200",
		"bytes 0-0/0",
		"bytes ss-ss",
		"bytes 0-100/999999999999999999999999999999999",
		"bytes 0-9223372036854775806/9223372036854775807",
		"junk bytes 0-1/2",
		"bytes -1-10/20",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, raw string) {
		cr, err := chunkupload.ParseContentRange(raw)
		if err != nil {
			return
		}
		if cr.Total <= 0 || cr.Start < 0 || cr.Start > cr.End || cr.End >= cr.Total {
			t.Fatalf("accepted invalid ContentRange %+v for %q", cr, raw)
		}
		length, ok := cr.Length()
		if !ok || length <= 0 || length > cr.Total {
			t.Fatalf("invalid ContentRange length (%d, %v) for %+v", length, ok, cr)
		}
	})
}

func FuzzParseClearTimestamp(f *testing.F) {
	seeds := []string{
		"-3 HOURS",
		"-30 minutes",
		"-1 day",
		"-1 day 2 hours",
		"-1 day -2 hours",
		"-2 weeks",
		"-1 hour 30 minutes",
		"+1 minute",
		"-3h",
		"now",
		"",
		"-999999999999999999999 hours",
		"not a timestamp",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	f.Fuzz(func(t *testing.T, expr string) {
		cutoff, err := chunkupload.ParseClearTimestamp(expr, now)
		cfg := chunkupload.DefaultConfig()
		cfg.ClearTimestamp = expr
		cfgErr := cfg.Validate()
		if err != nil {
			if cfgErr == nil {
				t.Fatalf("Config.Validate accepted unparseable timestamp %q", expr)
			}
			return
		}
		// Any timestamp resolving in the future MUST be rejected by Config.Validate.
		if cutoff.After(now) && cfgErr == nil {
			t.Fatalf("Config.Validate accepted future cutoff %v (now=%v) for %q", cutoff, now, expr)
		}
	})
}

func FuzzNamingAndStorageKey(f *testing.F) {
	f.Add("dz", "report.pdf", "../../../etc/passwd", "sess-1", "owner-1", 1)
	f.Add("fjs", "abc\u00ADde\u200Df/../x", "abc\x00def", "", "", 2)
	f.Add("rjs", strings.Repeat("a", 500), strings.Repeat("../", 100), "s", "u", 99)
	f.Add("cnr", "a/b\\c", "tok", "", "", -5)
	f.Add("plupload", "file.bin", "id", "sess", "owner", 100000)

	layout, err := chunkupload.NewStorageLayout("chunks")
	if err != nil {
		f.Fatalf("NewStorageLayout: %v", err)
	}
	cfg := chunkupload.DefaultConfig()

	f.Fuzz(func(t *testing.T, handlerID, origName, token, sessionID, ownerID string, idx int) {
		req := &chunkupload.Request{
			SessionID: sessionID,
			OwnerID:   ownerID,
			ClientIP:  "192.0.2.1",
			UserAgent: "fuzz-agent",
		}
		key := chunkupload.DeriveStorageKey(handlerID, origName, req, cfg, token)
		if err := chunkupload.ValidateStorageKey(key); err != nil {
			t.Fatalf("DeriveStorageKey produced invalid key %q: %v", key, err)
		}
		dir, err := layout.DirectoryForKey(key)
		if err != nil {
			t.Fatalf("DirectoryForKey: %v", err)
		}
		if strings.Contains(dir, "..") || strings.Contains(dir, `\`) || strings.HasPrefix(dir, "/") {
			t.Fatalf("unsafe directory %q", dir)
		}
		merged, err := layout.MergedPathForKey(key)
		if err != nil {
			t.Fatalf("MergedPathForKey: %v", err)
		}
		if strings.Contains(merged, "..") || strings.Contains(merged, `\`) || strings.HasPrefix(merged, "/") {
			t.Fatalf("unsafe merged path %q", merged)
		}
		partPath, partErr := layout.PartPathForKey(key, idx)
		if partErr == nil {
			if idx < 1 || idx > chunkupload.HardMaxChunks {
				t.Fatalf("PartPathForKey accepted out-of-range idx %d: %q", idx, partPath)
			}
			if strings.Contains(partPath, "..") || strings.Contains(partPath, `\`) || strings.HasPrefix(partPath, "/") {
				t.Fatalf("unsafe part path %q", partPath)
			}
		}

		// Exercise CreateChunkFileName with both optional additionalName and chunk index.
		add := token
		chunkName := chunkupload.CreateChunkFileName(handlerID, origName, req, cfg, &add, &idx)
		if !strings.HasSuffix(chunkName, ".part") {
			t.Fatalf("CreateChunkFileName %q missing .part suffix", chunkName)
		}

		sanitized := chunkupload.SanitizeAdditionalName(token)
		if len(sanitized) > 40 {
			t.Fatalf("SanitizeAdditionalName exceeded 40 bytes: %d", len(sanitized))
		}
		for _, r := range sanitized {
			if r == '/' || r == '\\' || unicode.Is(unicode.C, r) {
				t.Fatalf("SanitizeAdditionalName left disallowed rune %U in %q", r, sanitized)
			}
		}
	})
}

func FuzzHandlerFactoryDetect(f *testing.F) {
	// Mask bits select which protocol fields are populated so every handler in
	// DefaultHandlerFactory (Content-Range, Plupload, simple-uploader, ng-file-upload,
	// Dropzone, Resumable.js, Flow.js, SingleUpload) is exercised independently.
	f.Add(uint8(0x01), "bytes 0-10/20", "0", "2", "uuid-1", "10", "10")        // Content-Range
	f.Add(uint8(0x02), "", "0", "2", "", "", "")                               // Plupload
	f.Add(uint8(0x04), "", "1", "3", "", "", "")                               // simple-uploader (chunkNumber/totalChunks)
	f.Add(uint8(0x08), "", "0", "20", "", "10", "10")                          // ng-file-upload
	f.Add(uint8(0x10), "", "0", "2", "dz-uuid-1", "", "")                      // Dropzone
	f.Add(uint8(0x20), "", "1", "3", "resumable-id-1", "", "")                 // Resumable.js
	f.Add(uint8(0x40), "", "1", "3", "flow-id-1", "", "")                      // Flow.js
	f.Add(uint8(0x00), "", "", "", "", "", "")                                 // SingleUpload fallback
	f.Add(uint8(0x01), "bytes ss-ss", "", "", "", "", "")                      // Malformed Content-Range
	f.Add(uint8(0xFF), "bytes 0-10/20", "1", "5", "../escape", "10", "999999") // Combined adversarial

	factory := chunkupload.DefaultHandlerFactory()
	cfg := chunkupload.DefaultConfig()

	f.Fuzz(func(t *testing.T, mask uint8, cr, numA, numB, id, sizeA, sizeB string) {
		headers := map[string]string{}
		params := map[string]string{}
		if mask&0x01 != 0 {
			headers["Content-Range"] = cr
		}
		if mask&0x02 != 0 {
			params["chunk"] = numA
			params["chunks"] = numB
		}
		if mask&0x04 != 0 {
			params["chunkNumber"] = numA
			params["totalChunks"] = numB
		}
		if mask&0x08 != 0 {
			params["_chunkNumber"] = numA
			params["_totalSize"] = numB
			params["_chunkSize"] = sizeA
			params["_currentChunkSize"] = sizeB
		}
		if mask&0x10 != 0 {
			params["dzuuid"] = id
			params["dzchunkindex"] = numA
			params["dztotalchunkcount"] = numB
		}
		if mask&0x20 != 0 {
			params["resumableIdentifier"] = id
			params["resumableChunkNumber"] = numA
			params["resumableTotalChunks"] = numB
		}
		if mask&0x40 != 0 {
			params["flowIdentifier"] = id
			params["flowChunkNumber"] = numA
			params["flowTotalChunks"] = numB
		}

		req := &chunkupload.Request{
			Headers: headers,
			Params:  params,
		}
		h, err := factory.Detect(req, "sample.bin", cfg)
		if err != nil {
			return
		}
		_ = h.Validate(cfg.Limits)
		_ = h.PercentageDone()
		_ = h.ChunkFileName()
		key := h.UploadKey()
		if key != "" {
			if err := chunkupload.ValidateStorageKey(key); err != nil {
				t.Fatalf("handler %s returned invalid UploadKey %q: %v", h.Kind(), key, err)
			}
		}
	})
}

func FuzzRequestFromHTTP(f *testing.F) {
	const bnd = "fuzzboundary123"
	validBody := "--" + bnd + "\r\n" +
		"Content-Disposition: form-data; name=\"dzuuid\"\r\n\r\n" +
		"dz-1\r\n" +
		"--" + bnd + "\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"../evil.txt\"\r\n" +
		"Content-Type: text/plain\r\n\r\n" +
		"hello\r\n" +
		"--" + bnd + "--\r\n"

	f.Add("multipart/form-data; boundary="+bnd, "bytes 0-4/5", "", "file", []byte(validBody))
	f.Add("multipart/form-data; boundary="+bnd, "bytes 0-4/5", "bytes 0-4/5", "file", []byte(validBody))
	f.Add("application/x-www-form-urlencoded", "", "", "", []byte("resumableIdentifier=id1&resumableChunkNumber=1"))
	f.Add("multipart/form-data; boundary=missing", "", "", "file", []byte("not multipart"))
	f.Add("text/plain", "bytes ss-ss", "", "", []byte("raw body"))

	limits := chunkupload.DefaultLimits()
	limits.MaxChunkSize = 1024
	limits.MaxTotalSize = 4096
	limits.MaxChunks = 16

	f.Fuzz(func(t *testing.T, contentType, cr1, cr2, fileField string, body []byte) {
		httpReq := httptest.NewRequest(http.MethodPost, "/upload?q=1", bytes.NewReader(body))
		if contentType != "" {
			httpReq.Header.Set("Content-Type", contentType)
		}
		if cr1 != "" {
			httpReq.Header.Add("Content-Range", cr1)
		}
		if cr2 != "" {
			httpReq.Header.Add("Content-Range", cr2)
		}

		req, cleanup, err := chunkupload.RequestFromHTTP(httpReq, fileField, limits)
		defer cleanup()
		if err != nil {
			return
		}
		// Duplicate Content-Range headers must never pass RequestFromHTTP.
		if cr1 != "" && cr2 != "" {
			t.Fatalf("RequestFromHTTP accepted duplicate Content-Range headers (%q, %q)", cr1, cr2)
		}
		if req.File != nil && req.File.Size > limits.MaxChunkSize {
			t.Fatalf("RequestFromHTTP accepted chunk size %d > MaxChunkSize %d", req.File.Size, limits.MaxChunkSize)
		}
	})
}
