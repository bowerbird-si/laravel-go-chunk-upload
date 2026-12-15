package chunkupload_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRootPackageUsesStdlibOnly guards the core portability and security
// boundary: root chunkupload production files must import only the Go standard
// library (no go.laravel.com or third-party dependencies), keeping GOARCH=386
// builds clean and free of go.laravel.com/pagination.
func TestRootPackageUsesStdlibOnly(t *testing.T) {
	t.Parallel()

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		path := filepath.Join(".", name)
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		checked++
		for _, imp := range file.Imports {
			importPath := strings.Trim(imp.Path.Value, `"`)
			firstSeg, _, _ := strings.Cut(importPath, "/")
			if strings.Contains(firstSeg, ".") {
				t.Errorf("%s imports disallowed package %q; root package must stay stdlib-only", path, importPath)
			}
		}
	}
	if checked == 0 {
		t.Fatal("expected at least one Go source file in root package")
	}
}
