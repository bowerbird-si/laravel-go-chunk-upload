package laravelchunkupload

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sort"
	"strings"
	"sync"

	"go.laravel.com/storage"
	"go.laravel.com/str"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

// DiskStore adapts a Laravel for Go [*storage.Disk] to [chunkupload.Store],
// confining every operation strictly beneath the configured chunks directory.
//
// DiskStore serializes uploads with a per-instance in-process lock table
// (suitable for single-process deployments on remote disks such as S3; direct
// callers of [NewDiskStore] must share one DiskStore instance per storage root
// to share that lock table). For local disks registered with [Package],
// [StorageFrom] automatically uses [chunkupload.LocalStore] to enforce verified
// symlink-free containment, atomic rmdir pruning, and cross-process advisory
// file locks on Unix.
type DiskStore struct {
	disk      *storage.Disk
	chunksDir string
	locks     *lockTable
}

type lockTable struct {
	mu    sync.Mutex
	locks map[string]*diskKeyLock
}

type diskKeyLock struct {
	sem  chan struct{}
	refs int
}

func newLockTable() *lockTable {
	return &lockTable{locks: make(map[string]*diskKeyLock)}
}

func (lt *lockTable) lock(ctx context.Context, key string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lt.mu.Lock()
	kl := lt.locks[key]
	if kl == nil {
		kl = &diskKeyLock{sem: make(chan struct{}, 1)}
		lt.locks[key] = kl
	}
	kl.refs++
	lt.mu.Unlock()

	releaseRef := func() {
		lt.mu.Lock()
		kl.refs--
		if kl.refs == 0 {
			delete(lt.locks, key)
		}
		lt.mu.Unlock()
	}

	select {
	case kl.sem <- struct{}{}:
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			<-kl.sem
			releaseRef()
		})
	}, nil
}

// NewDiskStore constructs a [DiskStore] confined to chunksDir on disk.
func NewDiskStore(disk *storage.Disk, chunksDir string) (*DiskStore, error) {
	return newDiskStoreWithLocks(disk, chunksDir, newLockTable())
}

func newDiskStoreWithLocks(disk *storage.Disk, chunksDir string, locks *lockTable) (*DiskStore, error) {
	if disk == nil {
		return nil, fmt.Errorf("%w: storage disk must not be nil", chunkupload.ErrInvalidConfig)
	}
	clean, err := chunkupload.SanitizeChunksDir(chunksDir)
	if err != nil {
		return nil, err
	}
	if locks == nil {
		locks = newLockTable()
	}
	return &DiskStore{
		disk:      disk,
		chunksDir: clean,
		locks:     locks,
	}, nil
}

func (s *DiskStore) qualify(relPath string, allowRoot bool) (string, error) {
	clean, err := chunkupload.CleanRelativePath(relPath, allowRoot)
	if err != nil {
		return "", err
	}
	if clean == "" {
		return s.chunksDir, nil
	}
	return s.chunksDir + "/" + clean, nil
}

// WriteAtomic implements [chunkupload.Store]. It spools r up to maxBytes before
// writing to the Laravel disk so oversized streams never land on storage.
func (s *DiskStore) WriteAtomic(ctx context.Context, relPath string, r io.Reader, maxBytes int64) (int64, error) {
	fullPath, err := s.qualify(relPath, false)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if maxBytes > chunkupload.HardMaxByteLimit {
		return 0, fmt.Errorf("%w: maxBytes exceeds safe ceiling", chunkupload.ErrInvalidConfig)
	}

	tmp, err := os.CreateTemp("", "laravelchunkupload-stage-*")
	if err != nil {
		return 0, &sanitizedStoreError{sentinel: chunkupload.ErrChunkSave, msg: "failed to create staging file", cause: err}
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}()

	limit := int64(-1)
	if maxBytes > 0 {
		limit = maxBytes
	}
	written, exceeded, copyErr := copyBounded(tmp, r, limit)
	if copyErr != nil {
		return 0, &sanitizedStoreError{sentinel: chunkupload.ErrChunkSave, msg: "failed to read chunk stream", cause: copyErr}
	}
	if exceeded {
		return 0, fmt.Errorf("%w: stream exceeded limit of %d bytes", chunkupload.ErrChunkSizeExceeded, maxBytes)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return 0, &sanitizedStoreError{sentinel: chunkupload.ErrChunkSave, msg: "failed to rewind staging file", cause: err}
	}
	if err := s.disk.WriteStream(ctx, fullPath, tmp); err != nil {
		return 0, &sanitizedStoreError{sentinel: chunkupload.ErrChunkSave, msg: "failed to write to storage disk", cause: err}
	}
	return written, nil
}

// Open implements [chunkupload.Store].
func (s *DiskStore) Open(ctx context.Context, relPath string) (io.ReadCloser, error) {
	fullPath, err := s.qualify(relPath, false)
	if err != nil {
		return nil, err
	}
	return s.disk.ReadStream(ctx, fullPath)
}

// Stat implements [chunkupload.Store].
func (s *DiskStore) Stat(ctx context.Context, relPath string) (chunkupload.FileMeta, error) {
	clean, err := chunkupload.CleanRelativePath(relPath, false)
	if err != nil {
		return chunkupload.FileMeta{}, err
	}
	meta, err := s.disk.Stat(ctx, s.chunksDir+"/"+clean)
	if err != nil {
		return chunkupload.FileMeta{}, err
	}
	return chunkupload.FileMeta{
		Path:    clean,
		Size:    meta.Size,
		ModTime: meta.LastModified,
	}, nil
}

// Delete implements [chunkupload.Store].
func (s *DiskStore) Delete(ctx context.Context, relPath string) error {
	fullPath, err := s.qualify(relPath, false)
	if err != nil {
		return err
	}
	return s.disk.Delete(ctx, fullPath)
}

// DeleteDir implements [chunkupload.Store].
//
// Because Laravel's [*storage.Disk] does not expose an atomic non-recursive
// rmdir operation, DiskStore validates relDir and avoids invoking recursive
// DeleteDirectory after a non-atomic emptiness check. Local disks configured
// through [Package] use [chunkupload.LocalStore] where DeleteDir is atomic.
func (s *DiskStore) DeleteDir(ctx context.Context, relDir string) error {
	if _, err := s.qualify(relDir, false); err != nil {
		return err
	}
	return ctx.Err()
}

// DeleteDirAll implements [chunkupload.Store]. Never deletes the chunks root itself.
func (s *DiskStore) DeleteDirAll(ctx context.Context, relDir string) error {
	fullDir, err := s.qualify(relDir, false)
	if err != nil {
		return err
	}
	return s.disk.DeleteDirectory(ctx, fullDir)
}

// ListFiles implements [chunkupload.Store].
func (s *DiskStore) ListFiles(ctx context.Context, relDir string, recursive bool) ([]chunkupload.FileMeta, error) {
	fullDir, err := s.qualify(relDir, true)
	if err != nil {
		return nil, err
	}
	exists, err := s.disk.DirectoryExists(ctx, fullDir)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}

	prefix := s.chunksDir + "/"
	seq := s.disk.Files(ctx, fullDir)
	if recursive {
		seq = s.disk.AllFiles(ctx, fullDir)
	}

	var files []chunkupload.FileMeta
	for p, iterErr := range seq {
		if iterErr != nil {
			if errors.Is(iterErr, fs.ErrNotExist) {
				continue
			}
			return nil, iterErr
		}
		if !strings.HasPrefix(p, prefix) {
			continue
		}
		rel := strings.TrimPrefix(p, prefix)
		cleanRel, cleanErr := chunkupload.CleanRelativePath(rel, false)
		if cleanErr != nil {
			continue
		}
		meta, statErr := s.disk.Stat(ctx, p)
		if errors.Is(statErr, fs.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return nil, statErr
		}
		files = append(files, chunkupload.FileMeta{
			Path:    cleanRel,
			Size:    meta.Size,
			ModTime: meta.LastModified,
		})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	return files, nil
}

// DirIsEmpty implements [chunkupload.Store].
func (s *DiskStore) DirIsEmpty(ctx context.Context, relDir string) (bool, error) {
	fullDir, err := s.qualify(relDir, false)
	if err != nil {
		return false, err
	}
	exists, err := s.disk.DirectoryExists(ctx, fullDir)
	if err != nil || !exists {
		return !exists, err
	}
	for _, iterErr := range s.disk.Files(ctx, fullDir) {
		if iterErr != nil {
			return false, iterErr
		}
		return false, nil
	}
	for _, iterErr := range s.disk.Directories(ctx, fullDir) {
		if iterErr != nil {
			return false, iterErr
		}
		return false, nil
	}
	return true, nil
}

// Lock implements [chunkupload.Store].
func (s *DiskStore) Lock(ctx context.Context, uploadKey string) (func(), error) {
	if err := chunkupload.ValidateStorageKey(uploadKey); err != nil {
		return nil, err
	}
	return s.locks.lock(ctx, s.chunksDir+"/"+uploadKey)
}

// StoreAs streams a completed [*chunkupload.SavedFile] to destinationDisk at
// directory/name, then deletes the temporary merged chunk file when removeSource
// is true.
//
// Both name (a single safe segment without slashes) and directory (an optional
// strictly relative path without leading or trailing slashes) are validated
// against raw input before joining. Never pass the untrusted ClientOriginalName
// directly as name.
func StoreAs(ctx context.Context, saved *chunkupload.SavedFile, destinationDisk *storage.Disk, directory, name string, removeSource bool) (string, error) {
	if saved == nil {
		return "", chunkupload.ErrMissingFile
	}
	if destinationDisk == nil {
		return "", fmt.Errorf("%w: destination disk must not be nil", chunkupload.ErrInvalidConfig)
	}
	if err := validateDestinationName(name); err != nil {
		return "", err
	}

	destPath := name
	if directory != "" {
		if err := validateDestinationDirectory(directory); err != nil {
			return "", err
		}
		destPath = directory + "/" + name
	}

	rc, err := saved.Open(ctx)
	if err != nil {
		return "", err
	}
	writeErr := destinationDisk.WriteStream(ctx, destPath, rc)
	closeErr := rc.Close()
	if writeErr != nil {
		return "", &sanitizedStoreError{sentinel: chunkupload.ErrChunkSave, msg: "failed to write assembled upload to destination disk", cause: writeErr}
	}
	if closeErr != nil {
		return "", &sanitizedStoreError{sentinel: chunkupload.ErrChunkSave, msg: "failed to close assembled upload stream", cause: closeErr}
	}
	if removeSource {
		_ = saved.Remove(ctx)
	}
	return destPath, nil
}

// Store streams a completed [*chunkupload.SavedFile] to destinationDisk under
// directory using a random 40-character filename (optionally keeping a safe
// lowercase alphanumeric extension such as "pdf" or "mp4"), and removes the
// temporary chunk file after copying.
func Store(ctx context.Context, saved *chunkupload.SavedFile, destinationDisk *storage.Disk, directory, extension string) (string, error) {
	name := str.Random(40)
	ext := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(extension)), ".")
	if ext != "" && isSafeExt(ext) {
		name += "." + ext
	}
	return StoreAs(ctx, saved, destinationDisk, directory, name, true)
}

func validateDestinationName(name string) error {
	if name == "" || strings.ContainsAny(name, "/\\\x00") || name == "." || name == ".." {
		return fmt.Errorf("%w: target filename must be a single safe path segment", chunkupload.ErrInvalidPath)
	}
	clean, err := chunkupload.CleanRelativePath(name, false)
	if err != nil || clean != name || strings.ContainsRune(clean, '/') {
		return fmt.Errorf("%w: target filename must be a single safe path segment", chunkupload.ErrInvalidPath)
	}
	return nil
}

func validateDestinationDirectory(directory string) error {
	if strings.HasPrefix(directory, "/") || strings.HasSuffix(directory, "/") || strings.ContainsAny(directory, "\\\x00") || strings.Contains(directory, "//") {
		return fmt.Errorf("%w: target directory must be a clean relative path without leading or trailing slashes", chunkupload.ErrInvalidPath)
	}
	clean, err := chunkupload.CleanRelativePath(directory, false)
	if err != nil || clean != directory {
		return fmt.Errorf("%w: target directory must be a clean relative path", chunkupload.ErrInvalidPath)
	}
	return nil
}

func isSafeExt(ext string) bool {
	if len(ext) == 0 || len(ext) > 16 {
		return false
	}
	for i := range len(ext) {
		c := ext[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return false
		}
	}
	return true
}

// copyBounded copies at most limit bytes from src to dst without ever adding 1
// to math.MaxInt64.
func copyBounded(dst io.Writer, src io.Reader, limit int64) (int64, bool, error) {
	if limit < 0 {
		n, err := io.Copy(dst, src)
		return n, false, err
	}
	n, err := io.Copy(dst, io.LimitReader(src, limit))
	if err != nil {
		return n, false, err
	}
	if n < limit {
		return n, false, nil
	}
	const maxEmptyReads = 100
	var probe [1]byte
	for range maxEmptyReads {
		extra, readErr := src.Read(probe[:])
		if extra > 0 {
			return n, true, nil
		}
		if errors.Is(readErr, io.EOF) {
			return n, false, nil
		}
		if readErr != nil {
			return n, false, readErr
		}
	}
	return n, false, io.ErrNoProgress
}

// sanitizedStoreError exposes a stable, path-free Error() string while
// preserving sentinel matching and the underlying cause via Unwrap().
type sanitizedStoreError struct {
	sentinel error
	msg      string
	cause    error
}

func (e *sanitizedStoreError) Error() string {
	return "laravelchunkupload: " + e.msg
}

func (e *sanitizedStoreError) Unwrap() []error {
	if e.cause == nil {
		return []error{e.sentinel}
	}
	return []error{e.sentinel, e.cause}
}
