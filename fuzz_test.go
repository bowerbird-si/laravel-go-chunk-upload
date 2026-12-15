package chunkupload_test

import (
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
		_, _ = chunkupload.ParseClearTimestamp(expr, now)
	})
}

func FuzzNamingAndStorageKey(f *testing.F) {
	f.Add("dz", "report.pdf", "../../../etc/passwd", "sess-1", 1)
	f.Add("fjs", "abc\u00ADde\u200Df/../x", "abc\x00def", "", 2)
	f.Add("rjs", strings.Repeat("a", 500), strings.Repeat("../", 100), "s", 99)

	layout, err := chunkupload.NewStorageLayout("chunks")
	if err != nil {
		f.Fatalf("NewStorageLayout: %v", err)
	}
	cfg := chunkupload.DefaultConfig()

	f.Fuzz(func(t *testing.T, handlerID, origName, token, sessionID string, idx int) {
		req := &chunkupload.Request{
			SessionID: sessionID,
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

		sanitized := chunkupload.SanitizeAdditionalName(token)
		if len(sanitized) > 40 {
			t.Fatalf("SanitizeAdditionalName exceeded 40 bytes: %d", len(sanitized))
		}
		for _, r := range sanitized {
			if r == '/' || r == '\\' || unicode.Is(unicode.C, r) {
				t.Fatalf("SanitizeAdditionalName left disallowed rune %U in %q", r, sanitized)
			}
		}
		_ = idx
	})
}

func FuzzHandlerFactoryDetect(f *testing.F) {
	f.Add("bytes 0-10/20", "0", "2", "uuid-1", "0", "2")
	f.Add("bytes ss-ss", "xx", "xx", "", "-1", "0")
	f.Add("", "", "", "../escape", "1", "999999999")

	factory := chunkupload.DefaultHandlerFactory()
	cfg := chunkupload.DefaultConfig()

	f.Fuzz(func(t *testing.T, cr, chunkNum, chunksTotal, uuid, ngNum, ngTotal string) {
		req := &chunkupload.Request{
			Headers: map[string]string{"Content-Range": cr},
			Params: map[string]string{
				"chunk":             chunkNum,
				"chunks":            chunksTotal,
				"dzuuid":            uuid,
				"dzchunkindex":      chunkNum,
				"dztotalchunkcount": chunksTotal,
				"_chunkNumber":      ngNum,
				"_totalSize":        ngTotal,
				"_chunkSize":        "10",
				"_currentChunkSize": "10",
			},
		}
		h, err := factory.Detect(req, "sample.bin", cfg)
		if err != nil {
			return
		}
		_ = h.Validate(cfg.Limits)
		_ = h.PercentageDone()
		_ = h.ChunkFileName()
	})
}
