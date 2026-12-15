package chunkupload

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

// FileMeta describes a stored file within a [Store].
type FileMeta struct {
	// Path is the forward-slash path relative to the chunks root.
	Path string
	// Size is the file length in bytes.
	Size int64
	// ModTime is the last modification timestamp.
	ModTime time.Time
}

// Store is the storage backend used by [ChunkStorage]. Every path passed to
// Store methods is a clean, relative forward-slash path inside the configured
// chunks root directory; implementations must reject any path that escapes the
// chunks root.
type Store interface {
	// WriteAtomic writes r to relPath atomically (via temp file + rename where
	// supported), enforcing maxBytes. If r yields more than maxBytes, the write
	// is discarded and ErrChunkSizeExceeded or ErrTotalSizeExceeded is returned.
	WriteAtomic(ctx context.Context, relPath string, r io.Reader, maxBytes int64) (int64, error)

	// Open opens relPath for reading. Returns an error matching fs.ErrNotExist
	// if missing.
	Open(ctx context.Context, relPath string) (io.ReadCloser, error)

	// Stat returns size and modification time for relPath. Returns an error
	// matching fs.ErrNotExist if missing.
	Stat(ctx context.Context, relPath string) (FileMeta, error)

	// Delete removes relPath. Deleting a missing file succeeds without error.
	Delete(ctx context.Context, relPath string) error

	// DeleteDir removes an empty directory at relDir. Never removes the root
	// directory itself.
	DeleteDir(ctx context.Context, relDir string) error

	// DeleteDirAll removes relDir and all its contents. Never removes the root
	// directory itself.
	DeleteDirAll(ctx context.Context, relDir string) error

	// ListFiles returns files inside relDir ("" for the chunks root).
	// When recursive is true, descends into subdirectories without following symlinks.
	ListFiles(ctx context.Context, relDir string, recursive bool) ([]FileMeta, error)

	// DirIsEmpty reports whether relDir has no files and no subdirectories.
	DirIsEmpty(ctx context.Context, relDir string) (bool, error)

	// Lock acquires an exclusive lock scoped to uploadKey (64-hex storage key)
	// and returns an unlock function.
	Lock(ctx context.Context, uploadKey string) (func(), error)
}

// CleanRelativePath validates that p is a clean, non-escaping relative path
// inside the chunks root. If allowRoot is true, "" is permitted and normalized to "".
func CleanRelativePath(p string, allowRoot bool) (string, error) {
	if p == "" {
		if allowRoot {
			return "", nil
		}
		return "", newError(ErrInvalidPath, "path", "storage path must not be empty", http.StatusBadRequest, nil)
	}
	if strings.ContainsRune(p, '\\') {
		return "", newError(ErrInvalidPath, "path", "storage path must not contain backslashes", http.StatusBadRequest, nil)
	}
	for _, r := range p {
		if r == 0 || unicode.Is(unicode.C, r) {
			return "", newError(ErrInvalidPath, "path", "storage path contains control characters", http.StatusBadRequest, nil)
		}
	}
	if strings.HasPrefix(p, "/") || (len(p) >= 2 && p[1] == ':') {
		return "", newError(ErrInvalidPath, "path", "storage path must be relative", http.StatusBadRequest, nil)
	}
	trimmed := strings.TrimRight(p, "/")
	if trimmed == "" {
		if allowRoot {
			return "", nil
		}
		return "", newError(ErrInvalidPath, "path", "storage path must not be root", http.StatusBadRequest, nil)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", newError(ErrInvalidPath, "path", "storage path contains invalid segment", http.StatusBadRequest, nil)
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "../") {
		return "", newError(ErrInvalidPath, "path", "storage path escapes root", http.StatusBadRequest, nil)
	}
	return cleaned, nil
}

// LocalStore stores chunks inside a dedicated local filesystem directory using
// Go's [os.Root] so symlinks and traversal paths can never escape the chunks
// root.
type LocalStore struct {
	rootDir string

	mu    sync.Mutex
	locks map[string]*keyLock
}

type keyLock struct {
	mu   sync.Mutex
	refs int
}

// NewLocalStore creates a [LocalStore] rooted at baseDir/<chunksDir>.
// baseDir is the disk root (for example a temporary or storage/app directory),
// and chunksDir is validated via [SanitizeChunksDir].
func NewLocalStore(baseDir, chunksDir string) (*LocalStore, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, newError(ErrInvalidConfig, "local-store", "base directory must not be empty", http.StatusInternalServerError, nil)
	}
	cleanChunks, err := SanitizeChunksDir(chunksDir)
	if err != nil {
		return nil, err
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, newError(ErrInvalidConfig, "local-store", "failed to resolve base directory", http.StatusInternalServerError, err)
	}
	rootDir := filepath.Join(absBase, filepath.FromSlash(cleanChunks))
	// Verify the joined root stays strictly inside absBase.
	rel, err := filepath.Rel(absBase, rootDir)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, newError(ErrInvalidPath, "local-store", "chunks directory escapes base directory", http.StatusInternalServerError, err)
	}
	return &LocalStore{
		rootDir: rootDir,
		locks:   make(map[string]*keyLock),
	}, nil
}

// RootDir returns the absolute local filesystem path of the chunks root directory.
func (s *LocalStore) RootDir() string {
	return s.rootDir
}

func (s *LocalStore) openRoot(create bool) (*os.Root, error) {
	if create {
		if err := os.MkdirAll(s.rootDir, 0o700); err != nil {
			return nil, newError(ErrChunkSave, "local-store", "failed to create chunks directory", http.StatusInternalServerError, err)
		}
	}
	root, err := os.OpenRoot(s.rootDir)
	if err != nil {
		return nil, err
	}
	return root, nil
}

// WriteAtomic implements [Store].
func (s *LocalStore) WriteAtomic(ctx context.Context, relPath string, r io.Reader, maxBytes int64) (int64, error) {
	clean, err := CleanRelativePath(relPath, false)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	root, err := s.openRoot(true)
	if err != nil {
		return 0, newError(ErrChunkSave, "write", "failed to open chunks root", http.StatusInternalServerError, err)
	}
	defer root.Close()

	dir := path.Dir(clean)
	if dir != "." {
		if err := root.MkdirAll(dir, 0o700); err != nil {
			return 0, newError(ErrChunkSave, "write", "failed to create upload directory", http.StatusInternalServerError, err)
		}
	}

	tmpName := path.Join(dir, ".tmp-"+randomHex(12))
	if dir == "." {
		tmpName = ".tmp-" + randomHex(12)
	}
	f, err := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, newError(ErrChunkSave, "write", "failed to create temporary chunk file", http.StatusInternalServerError, err)
	}

	var written int64
	var copyErr error
	if maxBytes > 0 {
		written, copyErr = io.Copy(f, io.LimitReader(r, maxBytes+1))
	} else {
		written, copyErr = io.Copy(f, r)
	}
	if copyErr == nil {
		copyErr = ctx.Err()
	}
	if copyErr == nil && maxBytes > 0 && written > maxBytes {
		_ = f.Close()
		_ = root.Remove(tmpName)
		return 0, newError(ErrChunkSizeExceeded, "write", fmt.Sprintf("stream exceeded maximum limit of %d bytes", maxBytes), http.StatusRequestEntityTooLarge, nil)
	}
	if copyErr == nil {
		copyErr = f.Sync()
	}
	if closeErr := f.Close(); copyErr == nil {
		copyErr = closeErr
	}
	if copyErr == nil {
		copyErr = root.Rename(tmpName, clean)
	}
	if copyErr != nil {
		_ = root.Remove(tmpName)
		if errors.Is(copyErr, context.Canceled) || errors.Is(copyErr, context.DeadlineExceeded) {
			return 0, copyErr
		}
		return 0, newError(ErrChunkSave, "write", "failed to commit chunk file", http.StatusInternalServerError, copyErr)
	}
	return written, nil
}

// Open implements [Store].
func (s *LocalStore) Open(ctx context.Context, relPath string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	clean, err := CleanRelativePath(relPath, false)
	if err != nil {
		return nil, err
	}
	root, err := s.openRoot(false)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	info, err := root.Lstat(clean)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, &fs.PathError{Op: "open", Path: clean, Err: fs.ErrInvalid}
	}
	f, err := root.Open(clean)
	if err != nil {
		return nil, err
	}
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() {
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		return nil, &fs.PathError{Op: "open", Path: clean, Err: fs.ErrInvalid}
	}
	return f, nil
}

// Stat implements [Store].
func (s *LocalStore) Stat(ctx context.Context, relPath string) (FileMeta, error) {
	if err := ctx.Err(); err != nil {
		return FileMeta{}, err
	}
	clean, err := CleanRelativePath(relPath, false)
	if err != nil {
		return FileMeta{}, err
	}
	root, err := s.openRoot(false)
	if err != nil {
		return FileMeta{}, err
	}
	defer root.Close()

	info, err := root.Lstat(clean)
	if err != nil {
		return FileMeta{}, err
	}
	if !info.Mode().IsRegular() {
		return FileMeta{}, &fs.PathError{Op: "stat", Path: clean, Err: fs.ErrNotExist}
	}
	return FileMeta{
		Path:    clean,
		Size:    info.Size(),
		ModTime: info.ModTime(),
	}, nil
}

// Delete implements [Store].
func (s *LocalStore) Delete(ctx context.Context, relPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clean, err := CleanRelativePath(relPath, false)
	if err != nil {
		return err
	}
	root, err := s.openRoot(false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()

	info, err := root.Lstat(clean)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		return &fs.PathError{Op: "delete", Path: clean, Err: fs.ErrInvalid}
	}
	err = root.Remove(clean)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// DeleteDir implements [Store].
func (s *LocalStore) DeleteDir(ctx context.Context, relDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clean, err := CleanRelativePath(relDir, false)
	if err != nil {
		return err
	}
	root, err := s.openRoot(false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()

	info, err := root.Lstat(clean)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil
	}
	err = root.Remove(clean)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// DeleteDirAll implements [Store].
func (s *LocalStore) DeleteDirAll(ctx context.Context, relDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clean, err := CleanRelativePath(relDir, false)
	if err != nil {
		return err
	}
	root, err := s.openRoot(false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()

	info, err := root.Lstat(clean)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil
	}
	return root.RemoveAll(clean)
}

// ListFiles implements [Store]. It inspects directory entries through [os.Root]
// using Lstat and skips symlinks so listing can never traverse outside the chunks root.
func (s *LocalStore) ListFiles(ctx context.Context, relDir string, recursive bool) ([]FileMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	clean, err := CleanRelativePath(relDir, true)
	if err != nil {
		return nil, err
	}
	root, err := s.openRoot(false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()

	var files []FileMeta
	if err := walkRootFiles(ctx, root, clean, recursive, &files); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	return files, nil
}

func walkRootFiles(ctx context.Context, root *os.Root, relDir string, recursive bool, out *[]FileMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target := relDir
	if target == "" {
		target = "."
	}
	dirFile, err := root.Open(target)
	if err != nil {
		return err
	}
	entries, readErr := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if readErr != nil {
		return readErr
	}

	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		// Never descend into internal lock directory.
		if relDir == "" && name == ".locks" {
			continue
		}
		child := name
		if relDir != "" {
			child = relDir + "/" + name
		}
		// Always Lstat via root to avoid following symlinks.
		info, lstatErr := root.Lstat(child)
		if errors.Is(lstatErr, fs.ErrNotExist) {
			continue
		}
		if lstatErr != nil {
			return lstatErr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if info.IsDir() {
			if recursive {
				if err := walkRootFiles(ctx, root, child, true, out); err != nil {
					return err
				}
			}
			continue
		}
		if info.Mode().IsRegular() {
			*out = append(*out, FileMeta{
				Path:    child,
				Size:    info.Size(),
				ModTime: info.ModTime(),
			})
		}
	}
	return nil
}

// DirIsEmpty implements [Store].
func (s *LocalStore) DirIsEmpty(ctx context.Context, relDir string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	clean, err := CleanRelativePath(relDir, false)
	if err != nil {
		return false, err
	}
	root, err := s.openRoot(false)
	if errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	defer root.Close()

	info, err := root.Lstat(clean)
	if errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return false, nil
	}
	f, err := root.Open(clean)
	if err != nil {
		return false, err
	}
	defer f.Close()

	entries, err := f.ReadDir(1)
	if errors.Is(err, io.EOF) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return len(entries) == 0, nil
}

// Lock implements [Store] using an in-process per-key mutex combined with an
// OS advisory lock file inside `<chunksRoot>/.locks/<key>.lock`.
func (s *LocalStore) Lock(ctx context.Context, uploadKey string) (func(), error) {
	if err := ValidateStorageKey(uploadKey); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	kl := s.locks[uploadKey]
	if kl == nil {
		kl = &keyLock{}
		s.locks[uploadKey] = kl
	}
	kl.refs++
	s.mu.Unlock()

	releaseInProcess := func() {
		s.mu.Lock()
		kl.refs--
		if kl.refs == 0 {
			delete(s.locks, uploadKey)
		}
		s.mu.Unlock()
	}

	kl.mu.Lock()
	if err := ctx.Err(); err != nil {
		kl.mu.Unlock()
		releaseInProcess()
		return nil, err
	}

	root, err := s.openRoot(true)
	if err != nil {
		kl.mu.Unlock()
		releaseInProcess()
		return nil, err
	}
	if err := root.MkdirAll(".locks", 0o700); err != nil {
		_ = root.Close()
		kl.mu.Unlock()
		releaseInProcess()
		return nil, newError(ErrChunkSave, "lock", "failed to create lock directory", http.StatusInternalServerError, err)
	}
	lockPath := ".locks/" + uploadKey + ".lock"
	lf, err := root.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		_ = root.Close()
		kl.mu.Unlock()
		releaseInProcess()
		return nil, newError(ErrChunkSave, "lock", "failed to open upload lock file", http.StatusInternalServerError, err)
	}
	if err := flockFile(lf); err != nil {
		_ = lf.Close()
		_ = root.Close()
		kl.mu.Unlock()
		releaseInProcess()
		return nil, newError(ErrChunkSave, "lock", "failed to acquire upload lock", http.StatusInternalServerError, err)
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			_ = funlockFile(lf)
			_ = lf.Close()
			_ = root.Close()
			kl.mu.Unlock()
			releaseInProcess()
		})
	}, nil
}

// ---------------------------------------------------------------------------
// ChunkStorage and ChunkFile
// ---------------------------------------------------------------------------

// ChunkFile represents a stored `.part` file managed by [ChunkStorage].
// PHP equivalent: Pion\Laravel\ChunkUpload\ChunkFile.
type ChunkFile struct {
	relPath string
	size    int64
	modTime time.Time
	storage *ChunkStorage
}

// Path returns the path relative to the disk root (prefixed with ChunksDir).
// PHP equivalent: ChunkFile::getPath().
func (f *ChunkFile) Path() string {
	return f.storage.layout.FullPath(f.relPath)
}

// RelativePath returns the path relative to the chunks directory root.
func (f *ChunkFile) RelativePath() string {
	return f.relPath
}

// Size returns the chunk file size in bytes.
func (f *ChunkFile) Size() int64 {
	return f.size
}

// ModTime returns the chunk file's last modification time.
// PHP equivalent: ChunkFile::getModifiedTime().
func (f *ChunkFile) ModTime() time.Time {
	return f.modTime
}

// Delete removes this chunk file from storage.
// PHP equivalent: ChunkFile::delete().
func (f *ChunkFile) Delete(ctx context.Context) error {
	return f.storage.store.Delete(ctx, f.relPath)
}

// String formats the chunk file similarly to PHP ChunkFile::__toString().
func (f *ChunkFile) String() string {
	return fmt.Sprintf("ChunkFile %s uploaded at %s", f.Path(), f.modTime.UTC().Format("2006-01-02 15:04:05"))
}

// ClearResult reports the outcome of [ChunkStorage.Clear].
type ClearResult struct {
	// Found is the number of stale .part files discovered before cutoff.
	Found int
	// Deleted is the number of stale .part files successfully deleted.
	Deleted int
	// DeletedPaths lists the disk-relative paths of deleted .part files.
	DeletedPaths []string
	// Failed lists individual file paths that could not be deleted.
	Failed []ClearFailure
}

// ClearFailure records an error encountered while deleting a single stale chunk file.
type ClearFailure struct {
	Path string
	Err  error
}

// ChunkStorage manages chunk directories, listing, and stale `.part` file
// cleanup strictly within the configured chunks folder.
// PHP equivalent: Pion\Laravel\ChunkUpload\Storage\ChunkStorage.
type ChunkStorage struct {
	store  Store
	cfg    Config
	layout StorageLayout
	now    func() time.Time
}

// NewChunkStorage constructs a [ChunkStorage] backed by store and cfg.
func NewChunkStorage(store Store, cfg Config) (*ChunkStorage, error) {
	if store == nil {
		return nil, newError(ErrInvalidConfig, "storage", "store must not be nil", http.StatusInternalServerError, nil)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	layout, err := NewStorageLayout(cfg.ChunksDir)
	if err != nil {
		return nil, err
	}
	return &ChunkStorage{
		store:  store,
		cfg:    cfg,
		layout: layout,
		now:    time.Now,
	}, nil
}

// WithClock overrides the clock used by [ChunkStorage.OldChunkFiles] and [ChunkStorage.Clear]
// (useful in deterministic tests).
func (cs *ChunkStorage) WithClock(now func() time.Time) *ChunkStorage {
	if now != nil {
		cs.now = now
	}
	return cs
}

// Config returns a copy of the storage configuration.
func (cs *ChunkStorage) Config() Config { return cs.cfg }

// Store returns the underlying [Store].
func (cs *ChunkStorage) Store() Store { return cs.store }

// Layout returns the [StorageLayout] used for sharded upload paths.
func (cs *ChunkStorage) Layout() StorageLayout { return cs.layout }

// Directory returns the configured chunks directory with a trailing slash.
// PHP equivalent: ChunkStorage::directory().
func (cs *ChunkStorage) Directory() string {
	return cs.layout.ChunksDir() + "/"
}

// DirectoryForKey returns the disk-relative directory (with trailing slash) for
// a validated 64-hex upload key.
// PHP equivalent: ChunkStorage::directoryForFile($fileId) (hash-hardened).
func (cs *ChunkStorage) DirectoryForKey(uploadKey string) (string, error) {
	rel, err := cs.layout.DirectoryForKey(uploadKey)
	if err != nil {
		return "", err
	}
	return cs.layout.FullPath(rel) + "/", nil
}

// MergedFilePathForKey returns the disk-relative merged `.part` path for a
// validated 64-hex upload key.
// PHP equivalent: ChunkStorage::mergedFilePathForFile($fileId) (hash-hardened).
func (cs *ChunkStorage) MergedFilePathForKey(uploadKey string) (string, error) {
	rel, err := cs.layout.MergedPathForKey(uploadKey)
	if err != nil {
		return "", err
	}
	return cs.layout.FullPath(rel), nil
}

// Files lists `.part` files directly inside the chunks root (non-recursive),
// optionally rejecting files for which reject returns true.
// PHP equivalent: ChunkStorage::files($rejectClosure).
func (cs *ChunkStorage) Files(ctx context.Context, reject func(string) bool) ([]*ChunkFile, error) {
	return cs.FilesByDirectory(ctx, "", false, reject)
}

// FilesByDirectory lists `.part` files inside relDir (relative to the chunks
// root). Only files ending in `.part` are returned.
// PHP equivalent: ChunkStorage::filesByDirectory($directory, $recursive, $rejectClosure).
func (cs *ChunkStorage) FilesByDirectory(ctx context.Context, relDir string, recursive bool, reject func(string) bool) ([]*ChunkFile, error) {
	metas, err := cs.store.ListFiles(ctx, relDir, recursive)
	if err != nil {
		return nil, err
	}
	var result []*ChunkFile
	for _, m := range metas {
		if !isPartFile(m.Path) {
			continue
		}
		full := cs.layout.FullPath(m.Path)
		if reject != nil && reject(full) {
			continue
		}
		result = append(result, &ChunkFile{
			relPath: m.Path,
			size:    m.Size,
			modTime: m.ModTime,
			storage: cs,
		})
	}
	return result, nil
}

// OldChunkFiles recursively lists `.part` files inside the chunks folder whose
// modification time is strictly before the configured clear cutoff.
// PHP equivalent: ChunkStorage::oldChunkFiles().
func (cs *ChunkStorage) OldChunkFiles(ctx context.Context) ([]*ChunkFile, error) {
	cutoff, err := cs.cfg.ClearCutoff(cs.now())
	if err != nil {
		return nil, err
	}
	allParts, err := cs.FilesByDirectory(ctx, "", true, nil)
	if err != nil {
		return nil, err
	}
	var stale []*ChunkFile
	for _, f := range allParts {
		if f.modTime.Before(cutoff) {
			stale = append(stale, f)
		}
	}
	return stale, nil
}

// DeleteEmptyDirectories removes empty upload directories starting at relDir
// and walking upward strictly beneath (never including) the chunks root.
// PHP equivalent: ChunkStorage::deleteEmptyDirectories($directory).
func (cs *ChunkStorage) DeleteEmptyDirectories(ctx context.Context, relDir string) error {
	clean, err := CleanRelativePath(relDir, true)
	if err != nil {
		return err
	}
	cur := clean
	for cur != "" && cur != "." {
		empty, err := cs.store.DirIsEmpty(ctx, cur)
		if err != nil {
			return err
		}
		if !empty {
			return nil
		}
		if err := cs.store.DeleteDir(ctx, cur); err != nil {
			return err
		}
		parent := path.Dir(cur)
		if parent == "." || parent == cur {
			break
		}
		cur = parent
	}
	return nil
}

// Clear deletes all stale `.part` files strictly inside the chunks directory
// and prunes empty ancestor upload directories left behind by deleted files.
// Non-`.part` files and directories outside the chunks folder are never touched.
// PHP equivalent: Pion\Laravel\ChunkUpload\Commands\ClearChunksCommand::handle().
func (cs *ChunkStorage) Clear(ctx context.Context) (ClearResult, error) {
	oldFiles, err := cs.OldChunkFiles(ctx)
	if err != nil {
		return ClearResult{}, err
	}
	res := ClearResult{Found: len(oldFiles)}
	for _, f := range oldFiles {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if err := f.Delete(ctx); err != nil {
			res.Failed = append(res.Failed, ClearFailure{Path: f.Path(), Err: err})
			continue
		}
		res.Deleted++
		res.DeletedPaths = append(res.DeletedPaths, f.Path())

		dir := path.Dir(f.relPath)
		if dir != "." && dir != "" {
			// Remove orphaned internal .state sidecar if no .part files remain in the same dir.
			_ = cs.cleanupOrphanState(ctx, dir)
			_ = cs.DeleteEmptyDirectories(ctx, dir)
		}
	}
	if ls, ok := cs.store.(*LocalStore); ok {
		cutoff, cutErr := cs.cfg.ClearCutoff(cs.now())
		if cutErr == nil {
			_ = ls.pruneStaleLocks(ctx, cutoff)
		}
	}
	return res, nil
}

func (s *LocalStore) pruneStaleLocks(ctx context.Context, cutoff time.Time) error {
	root, err := s.openRoot(false)
	if err != nil {
		return nil
	}
	defer root.Close()

	dir, err := root.Open(".locks")
	if err != nil {
		return nil
	}
	entries, err := dir.ReadDir(-1)
	_ = dir.Close()
	if err != nil {
		return nil
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".lock") {
			continue
		}
		lockRel := ".locks/" + name
		info, lstatErr := root.Lstat(lockRel)
		if lstatErr != nil || !info.Mode().IsRegular() {
			continue
		}
		if info.ModTime().Before(cutoff) {
			key := strings.TrimSuffix(name, ".lock")
			s.mu.Lock()
			_, active := s.locks[key]
			s.mu.Unlock()
			if !active {
				_ = root.Remove(lockRel)
			}
		}
	}
	return nil
}

func (cs *ChunkStorage) cleanupOrphanState(ctx context.Context, relDir string) error {
	metas, err := cs.store.ListFiles(ctx, relDir, false)
	if err != nil {
		return err
	}
	hasState := false
	for _, m := range metas {
		if path.Base(m.Path) == ".state" {
			hasState = true
			continue
		}
		// Another file exists (e.g. a non-.part file or fresh .part file).
		return nil
	}
	if hasState {
		return cs.store.Delete(ctx, relDir+"/.state")
	}
	return nil
}

func isPartFile(p string) bool {
	base := path.Base(p)
	return strings.HasSuffix(base, "."+ChunkExtension) && !strings.HasPrefix(base, ".tmp-")
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
