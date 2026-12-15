package laravelchunkupload_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"go.laravel.com/console"

	"github.com/bowerbird-si/laravel-go-chunk-upload/laravelchunkupload"
)

func TestAdapterConfigAndCommandMatchPHPFixtures(t *testing.T) {
	t.Parallel()

	// 1. Config defaults and command signature/description.
	rawCfg, err := os.ReadFile(filepath.Join("..", "testdata", "conformance", "config-defaults.json"))
	if err != nil {
		t.Fatalf("read config-defaults.json: %v", err)
	}
	var cfgFixture struct {
		Cases []struct {
			ID          string `json:"id"`
			Default     any    `json:"default"`
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(rawCfg, &cfgFixture); err != nil {
		t.Fatalf("unmarshal config-defaults.json: %v", err)
	}

	defaults := laravelchunkupload.DefaultConfig()
	cmd := &laravelchunkupload.ClearChunksCommand{}

	for _, tc := range cfgFixture.Cases {
		switch tc.ID {
		case "config-storage-chunks":
			if defaults.ChunksDir != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, defaults.ChunksDir, tc.Default)
			}
		case "config-storage-disk":
			if defaults.Disk != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, defaults.Disk, tc.Default)
			}
		case "config-clear-timestamp":
			if defaults.ClearTimestamp != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, defaults.ClearTimestamp, tc.Default)
			}
		case "config-clear-schedule-enabled":
			if defaults.ScheduleEnabled != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, defaults.ScheduleEnabled, tc.Default)
			}
		case "config-clear-schedule-cron":
			if defaults.ScheduleCron != tc.Default {
				t.Errorf("%s: got %q, want %v", tc.ID, defaults.ScheduleCron, tc.Default)
			}
		case "config-chunk-name-use-session":
			if defaults.UseSessionForName != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, defaults.UseSessionForName, tc.Default)
			}
		case "config-chunk-name-use-browser":
			if defaults.UseBrowserInfoForName != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, defaults.UseBrowserInfoForName, tc.Default)
			}
		case "config-logging-enabled":
			if defaults.LoggingEnabled != tc.Default {
				t.Errorf("%s: got %v, want %v", tc.ID, defaults.LoggingEnabled, tc.Default)
			}
		case "config-handlers-custom":
			if len(defaults.CustomHandlers) != 0 {
				t.Errorf("%s: default CustomHandlers len=%d, want 0", tc.ID, len(defaults.CustomHandlers))
			}
		case "config-handlers-override":
			if len(defaults.OverrideHandlers) != 0 {
				t.Errorf("%s: default OverrideHandlers len=%d, want 0", tc.ID, len(defaults.OverrideHandlers))
			}
		case "command-clear-signature":
			if cmd.Name() != tc.Name {
				t.Errorf("command name = %q, want %q", cmd.Name(), tc.Name)
			}
			if cmd.Description() != tc.Description {
				t.Errorf("command description = %q, want %q", cmd.Description(), tc.Description)
			}
		}
	}

	// 2. ClearChunksCommand outputs and remaining trees match all 3 PHP clear fixtures.
	rawClear, err := os.ReadFile(filepath.Join("..", "testdata", "conformance", "storage-and-clear.json"))
	if err != nil {
		t.Fatalf("read storage-and-clear.json: %v", err)
	}
	var clearFixture struct {
		Cases []struct {
			ID            string   `json:"id"`
			Output        string   `json:"output"`
			RemainingTree []string `json:"remaining_tree"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(rawClear, &clearFixture); err != nil {
		t.Fatalf("unmarshal storage-and-clear.json: %v", err)
	}

	type entry struct {
		path string
		age  time.Duration
		dir  bool
	}
	clearCases := map[string][]entry{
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

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for _, tc := range clearFixture.Cases {
		entries, ok := clearCases[tc.ID]
		if !ok {
			continue
		}
		t.Run(tc.ID, func(t *testing.T) {
			t.Parallel()
			app, localRoot := newTestApp(t, nil, func(cfg *laravelchunkupload.Config) {
				cfg.Now = func() time.Time { return now }
			})
			for _, e := range entries {
				full := filepath.Join(localRoot, filepath.FromSlash(strings.TrimSuffix(e.path, "/")))
				if e.dir {
					if err := os.MkdirAll(full, 0o755); err != nil {
						t.Fatalf("mkdir %s: %v", full, err)
					}
					continue
				}
				if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
					t.Fatalf("mkdir parent: %v", err)
				}
				if err := os.WriteFile(full, []byte("synthetic"), 0o600); err != nil {
					t.Fatalf("write: %v", err)
				}
				mod := now.Add(-e.age)
				if err := os.Chtimes(full, mod, mod); err != nil {
					t.Fatalf("chtimes: %v", err)
				}
			}

			var out bytes.Buffer
			if err := app.Call(context.Background(), console.New(nil, &out, &out), "uploads:clear"); err != nil {
				t.Fatalf("uploads:clear: %v\n%s", err, out.String())
			}
			if !strings.Contains(out.String(), tc.Output) {
				t.Errorf("%s: output %q does not contain %q", tc.ID, out.String(), tc.Output)
			}

			gotTree := collectAdapterTree(t, localRoot)
			if len(gotTree) != len(tc.RemainingTree) {
				t.Fatalf("%s: tree mismatch:\ngot:  %v\nwant: %v", tc.ID, gotTree, tc.RemainingTree)
			}
			for i := range gotTree {
				if gotTree[i] != tc.RemainingTree[i] {
					t.Errorf("%s: tree[%d]=%q, want %q", tc.ID, i, gotTree[i], tc.RemainingTree[i])
				}
			}
		})
	}
}

func collectAdapterTree(t *testing.T, root string) []string {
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
