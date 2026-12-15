package chunkupload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
)

// SavedFile represents an assembled upload (or a single-upload pass-through).
type SavedFile struct {
	originalName string
	contentType  string
	size         int64
	store        Store
	relPath      string
	fullPath     string
	singleChunk  *UploadedChunk
}

// ClientOriginalName returns the client-supplied original filename (untrusted).
func (f *SavedFile) ClientOriginalName() string {
	if f == nil {
		return ""
	}
	return f.originalName
}

// ClientMimeType returns the client-supplied MIME type (untrusted).
func (f *SavedFile) ClientMimeType() string {
	if f == nil {
		return ""
	}
	return f.contentType
}

// Size returns the assembled file size in bytes (or -1 if unknown on a single upload).
func (f *SavedFile) Size() int64 {
	if f == nil {
		return 0
	}
	return f.size
}

// DiskPath returns the disk-relative path of the assembled `.part` file inside
// chunk storage, or "" for a single-request upload that was not written to chunk storage.
func (f *SavedFile) DiskPath() string {
	if f == nil {
		return ""
	}
	return f.fullPath
}

// RelativePath returns the chunks-root-relative path of the assembled `.part`
// file, or "" for a single-request upload.
func (f *SavedFile) RelativePath() string {
	if f == nil {
		return ""
	}
	return f.relPath
}

// Open opens the assembled file for streaming reads. Callers must close the
// returned [io.ReadCloser].
func (f *SavedFile) Open(ctx context.Context) (io.ReadCloser, error) {
	if f == nil {
		return nil, newError(ErrMissingFile, "open", "saved file is nil", http.StatusBadRequest, nil)
	}
	if f.singleChunk != nil {
		if f.singleChunk.Open == nil {
			return nil, newError(ErrMissingFile, "open", "uploaded chunk cannot be opened", http.StatusBadRequest, nil)
		}
		return f.singleChunk.Open()
	}
	return f.store.Open(ctx, f.relPath)
}

// ReadAll reads the complete file up to maxBytes into memory.
func (f *SavedFile) ReadAll(ctx context.Context, maxBytes int64) ([]byte, error) {
	rc, err := f.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	if maxBytes > 0 {
		data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > maxBytes {
			return nil, newError(ErrTotalSizeExceeded, "read", fmt.Sprintf("file exceeds read limit of %d bytes", maxBytes), http.StatusRequestEntityTooLarge, nil)
		}
		return data, nil
	}
	return io.ReadAll(rc)
}

// WriteTo copies the assembled file to w and returns the number of bytes written.
func (f *SavedFile) WriteTo(ctx context.Context, w io.Writer) (int64, error) {
	rc, err := f.Open(ctx)
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	return io.Copy(w, rc)
}

// Remove deletes the assembled `.part` file from chunk storage once the
// application has moved or consumed it. No-op for single-request uploads.
func (f *SavedFile) Remove(ctx context.Context) error {
	if f == nil || f.store == nil || f.relPath == "" {
		return nil
	}
	return f.store.Delete(ctx, f.relPath)
}

// SaveResult is returned by [FileReceiver.Receive].
// PHP equivalent: Pion\Laravel\ChunkUpload\Save\AbstractSave, SingleSave, ChunkSave, ParallelSave.
type SaveResult struct {
	finished bool
	handler  Handler
	cfg      Config
	storage  *ChunkStorage
	file     *SavedFile
	chunk    *UploadedChunk
}

// IsFinished reports whether the entire file upload has finished and [SaveResult.File]
// holds the complete assembled file.
// PHP equivalent: AbstractSave::isFinished().
func (s *SaveResult) IsFinished() bool {
	return s != nil && s.finished
}

// IsValid reports whether the incoming upload was valid.
// PHP equivalent: AbstractSave::isValid().
func (s *SaveResult) IsValid() bool {
	return s != nil && s.chunk != nil && s.chunk.IsValid()
}

// Handler returns the [Handler] that processed this request.
// PHP equivalent: AbstractSave::handler().
func (s *SaveResult) Handler() Handler {
	if s == nil {
		return nil
	}
	return s.handler
}

// Config returns the active [Config].
// PHP equivalent: AbstractSave::config().
func (s *SaveResult) Config() Config {
	if s == nil {
		return Config{}
	}
	return s.cfg
}

// File returns the final assembled [*SavedFile] when [SaveResult.IsFinished] is
// true, or nil while more chunks are still expected.
// PHP equivalent: ChunkSave::getFile() (returning the complete file when finished).
func (s *SaveResult) File() *SavedFile {
	if s == nil || !s.finished {
		return nil
	}
	return s.file
}

// UploadedChunk returns the raw chunk from the current HTTP request.
// PHP equivalent: AbstractSave::getUploadedFile().
func (s *SaveResult) UploadedChunk() *UploadedChunk {
	if s == nil {
		return nil
	}
	return s.chunk
}

// PercentageDone returns the handler's completion percentage (0..100).
func (s *SaveResult) PercentageDone() int {
	if s == nil || s.handler == nil {
		return 0
	}
	return s.handler.PercentageDone()
}

// Response builds the standard JSON response payload expected by the detected
// JavaScript upload library.
func (s *SaveResult) Response() SaveResponse {
	if s == nil {
		return SaveResponse{}
	}
	resp := SaveResponse{
		Status: true,
		Done:   s.PercentageDone(),
	}
	if s.finished && s.file != nil && s.handler != nil && s.handler.Kind() == HandlerContentRange {
		resp.Files = []FileResponse{
			{
				Name: SanitizeAdditionalName(s.file.ClientOriginalName()),
				Size: s.file.Size(),
				Type: s.file.ClientMimeType(),
			},
		}
	}
	return resp
}

// FileReceiver orchestrates handler detection, quota checks, chunk storage, and
// atomic assembly for incoming upload requests.
// PHP equivalent: Pion\Laravel\ChunkUpload\Receiver\FileReceiver.
type FileReceiver struct {
	req     *Request
	storage *ChunkStorage
	factory *HandlerFactory
	handler Handler
	cfg     Config
}

// ReceiverOption configures [NewFileReceiver].
type ReceiverOption func(*receiverOptions)

type receiverOptions struct {
	factory *HandlerFactory
	handler Handler
}

// WithHandlerFactory sets a custom [HandlerFactory] for handler auto-detection.
func WithHandlerFactory(factory *HandlerFactory) ReceiverOption {
	return func(o *receiverOptions) {
		o.factory = factory
	}
}

// WithHandler forces a specific [Handler] instead of running auto-detection.
func WithHandler(handler Handler) ReceiverOption {
	return func(o *receiverOptions) {
		o.handler = handler
	}
}

// NewFileReceiver prepares a [FileReceiver] for req using storage.
//
// If req.File is nil, IsUploaded() returns false and Receive() returns
// [ErrMissingFile]. If req.File carries an upload error, NewFileReceiver
// returns [ErrUploadFailed].
// PHP equivalent: FileReceiver::__construct().
func NewFileReceiver(req *Request, storage *ChunkStorage, opts ...ReceiverOption) (*FileReceiver, error) {
	if storage == nil {
		return nil, newError(ErrInvalidConfig, "receiver", "chunk storage must not be nil", http.StatusInternalServerError, nil)
	}
	var ro receiverOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}
	factory := ro.factory
	if factory == nil {
		factory = DefaultHandlerFactory()
	}

	r := &FileReceiver{
		req:     req,
		storage: storage,
		factory: factory,
		cfg:     storage.Config(),
	}

	if !r.IsUploaded() {
		return r, nil
	}
	if !req.File.IsValid() {
		return nil, newError(ErrUploadFailed, "receiver", "uploaded chunk is not valid", http.StatusBadRequest, req.File.Err)
	}

	if ro.handler != nil {
		r.handler = ro.handler
	} else {
		h, err := factory.Detect(req, req.File.OriginalName, r.cfg)
		if err != nil {
			return nil, err
		}
		r.handler = h
	}
	return r, nil
}

// IsUploaded reports whether the request contains a file upload.
// PHP equivalent: FileReceiver::isUploaded().
func (r *FileReceiver) IsUploaded() bool {
	return r != nil && r.req != nil && r.req.File != nil
}

// Handler returns the detected [Handler], or nil if no file was uploaded.
func (r *FileReceiver) Handler() Handler {
	if r == nil {
		return nil
	}
	return r.handler
}

// Receive validates quotas and range invariants, stores the incoming chunk (if
// chunked), and atomically merges the final file when all chunks are complete.
// PHP equivalent: FileReceiver::receive().
func (r *FileReceiver) Receive(ctx context.Context) (*SaveResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !r.IsUploaded() || r.handler == nil {
		return nil, newError(ErrMissingFile, "receive", "the request is missing a file", http.StatusBadRequest, nil)
	}

	limits := r.cfg.Limits
	if err := r.handler.Validate(limits); err != nil {
		return nil, err
	}

	// Fast-fail declared chunk size before opening or reading the stream.
	if r.req.File.Size > limits.MaxChunkSize {
		return nil, newError(ErrChunkSizeExceeded, "receive", fmt.Sprintf("chunk size %d exceeds maximum %d", r.req.File.Size, limits.MaxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}

	// Single upload pass-through (SingleSave).
	if r.handler.Kind() == HandlerSingle {
		if r.req.File.Size > limits.MaxTotalSize {
			return nil, newError(ErrTotalSizeExceeded, "receive", fmt.Sprintf("upload size %d exceeds maximum %d", r.req.File.Size, limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
		}
		return &SaveResult{
			finished: true,
			handler:  r.handler,
			cfg:      r.cfg,
			storage:  r.storage,
			chunk:    r.req.File,
			file: &SavedFile{
				originalName: r.req.File.OriginalName,
				contentType:  r.req.File.ContentType,
				size:         r.req.File.Size,
				singleChunk:  r.req.File,
			},
		}, nil
	}

	if r.handler.IsParallel() {
		return r.saveParallel(ctx)
	}
	return r.saveSequential(ctx)
}

// HasChunk reports whether the chunk identified by req is already stored (useful
// for Resumable.js and Flow.js GET test-chunk probes).
func HasChunk(ctx context.Context, req *Request, originalName string, storage *ChunkStorage, factory *HandlerFactory) (bool, error) {
	if storage == nil {
		return false, newError(ErrInvalidConfig, "has-chunk", "chunk storage must not be nil", http.StatusInternalServerError, nil)
	}
	if factory == nil {
		factory = DefaultHandlerFactory()
	}
	h, err := factory.Detect(req, originalName, storage.Config())
	if err != nil {
		return false, err
	}
	if !h.IsParallel() {
		return false, nil
	}
	if err := h.Validate(storage.Config().Limits); err != nil {
		return false, err
	}
	partPath, err := storage.Layout().PartPathForKey(h.UploadKey(), h.ChunkIndex())
	if err != nil {
		return false, err
	}
	_, err = storage.Store().Stat(ctx, partPath)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// ---------------------------------------------------------------------------
// Sequential chunk saving (ContentRange, Plupload, simple-uploader, ng-file-upload)
// ---------------------------------------------------------------------------

type sequentialState struct {
	HandlerKind   HandlerKind `json:"handler_kind"`
	LastChunk     int         `json:"last_chunk"`
	ChunkCount    int         `json:"chunk_count"`
	TotalChunks   int         `json:"total_chunks"`
	ReceivedBytes int64       `json:"received_bytes"`
	DeclaredTotal int64       `json:"declared_total"`
}

func (r *FileReceiver) saveSequential(ctx context.Context) (*SaveResult, error) {
	uploadKey := r.handler.UploadKey()
	if err := ValidateStorageKey(uploadKey); err != nil {
		return nil, err
	}

	unlock, err := r.storage.Store().Lock(ctx, uploadKey)
	if err != nil {
		return nil, err
	}
	defer unlock()

	layout := r.storage.Layout()
	store := r.storage.Store()
	limits := r.cfg.Limits

	mergedRel, err := layout.MergedPathForKey(uploadKey)
	if err != nil {
		return nil, err
	}
	metaRel, err := layout.MetaPathForKey(uploadKey)
	if err != nil {
		return nil, err
	}
	uploadDirRel, err := layout.DirectoryForKey(uploadKey)
	if err != nil {
		return nil, err
	}

	// Read the incoming chunk into a bounded temporary file so we know its exact
	// byte length and enforce MaxChunkSize BEFORE mutating any upload state.
	chunkTempPath, chunkSize, cleanupTemp, err := spoolChunkToTemp(ctx, r.req.File, limits.MaxChunkSize)
	if err != nil {
		return nil, err
	}
	defer cleanupTemp()

	cr, isContentRange := r.handler.ContentRange()
	if isContentRange {
		expectedLen, ok := cr.Length()
		if !ok || chunkSize != expectedLen {
			return nil, newError(ErrInvalidContentRange, "save", fmt.Sprintf("chunk payload size %d does not match Content-Range length %d", chunkSize, expectedLen), http.StatusRequestedRangeNotSatisfiable, nil)
		}
	}

	// Load prior sequential state if this is not the first chunk.
	var state sequentialState
	if r.handler.IsFirstChunk() {
		// Fresh upload start: remove any abandoned prior parts, merged file, and state.
		_ = store.Delete(ctx, mergedRel)
		_ = store.DeleteDirAll(ctx, uploadDirRel)
		state = sequentialState{
			HandlerKind: r.handler.Kind(),
			TotalChunks: r.handler.TotalChunks(),
		}
		if isContentRange {
			state.DeclaredTotal = cr.Total
		}
	} else {
		var loadErr error
		state, loadErr = loadSequentialState(ctx, store, metaRel)
		if loadErr != nil {
			if isContentRange {
				return nil, newError(ErrInvalidContentRange, "save", "received non-initial Content-Range without prior upload state", http.StatusRequestedRangeNotSatisfiable, loadErr)
			}
			return nil, newError(ErrInvalidChunkParams, "save", "received non-initial chunk without prior upload state", http.StatusBadRequest, loadErr)
		}
		if state.HandlerKind != r.handler.Kind() {
			return nil, newError(ErrInvalidChunkParams, "save", "handler kind changed mid-upload", http.StatusBadRequest, nil)
		}
		if isContentRange {
			if state.DeclaredTotal != cr.Total {
				return nil, newError(ErrInvalidContentRange, "save", "Content-Range total changed mid-upload", http.StatusRequestedRangeNotSatisfiable, nil)
			}
			if cr.Start < state.ReceivedBytes {
				return nil, newError(ErrInvalidContentRange, "save", fmt.Sprintf("overlapping Content-Range start %d < received offset %d", cr.Start, state.ReceivedBytes), http.StatusRequestedRangeNotSatisfiable, nil)
			}
			if cr.Start > state.ReceivedBytes {
				return nil, newError(ErrInvalidContentRange, "save", fmt.Sprintf("out-of-order Content-Range start %d > expected offset %d", cr.Start, state.ReceivedBytes), http.StatusRequestedRangeNotSatisfiable, nil)
			}
		} else {
			if state.TotalChunks != r.handler.TotalChunks() {
				return nil, newError(ErrInvalidChunkParams, "save", "total chunks changed mid-upload", http.StatusBadRequest, nil)
			}
			if r.handler.ChunkIndex() != state.LastChunk+1 {
				return nil, newError(ErrInvalidChunkParams, "save", fmt.Sprintf("unexpected sequential chunk %d (expected %d)", r.handler.ChunkIndex(), state.LastChunk+1), http.StatusBadRequest, nil)
			}
		}
	}

	// Enforce chunk count and cumulative total size quotas BEFORE committing.
	nextSeqIndex := state.ChunkCount + 1
	if nextSeqIndex > limits.MaxChunks {
		return nil, newError(ErrChunkCountExceeded, "save", fmt.Sprintf("chunk count exceeds maximum %d", limits.MaxChunks), http.StatusRequestEntityTooLarge, nil)
	}
	if chunkSize > limits.MaxTotalSize-state.ReceivedBytes {
		return nil, newError(ErrTotalSizeExceeded, "save", fmt.Sprintf("accumulated upload size exceeds maximum %d bytes", limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
	}
	newTotal := state.ReceivedBytes + chunkSize

	if isContentRange && r.handler.IsLastChunk() && newTotal != cr.Total {
		return nil, newError(ErrInvalidContentRange, "save", fmt.Sprintf("final assembled size %d does not match Content-Range total %d", newTotal, cr.Total), http.StatusRequestedRangeNotSatisfiable, nil)
	}

	// Fast path: single-chunk sequential upload (both first and last) writes directly to mergedRel.
	if r.handler.IsFirstChunk() && r.handler.IsLastChunk() {
		src, err := os.Open(chunkTempPath)
		if err != nil {
			return nil, newError(ErrChunkSave, "save", "failed to open spooled chunk", http.StatusInternalServerError, err)
		}
		_, writeErr := store.WriteAtomic(ctx, mergedRel, src, limits.MaxTotalSize)
		_ = src.Close()
		if writeErr != nil {
			return nil, writeErr
		}
		return &SaveResult{
			finished: true,
			handler:  r.handler,
			cfg:      r.cfg,
			storage:  r.storage,
			chunk:    r.req.File,
			file: &SavedFile{
				originalName: r.req.File.OriginalName,
				contentType:  r.req.File.ContentType,
				size:         newTotal,
				store:        store,
				relPath:      mergedRel,
				fullPath:     layout.FullPath(mergedRel),
			},
		}, nil
	}

	// Store this chunk atomically as <uploadDir>/<nextSeqIndex>.part (O(N) total I/O).
	partRel, err := layout.PartPathForKey(uploadKey, nextSeqIndex)
	if err != nil {
		return nil, err
	}
	src, err := os.Open(chunkTempPath)
	if err != nil {
		return nil, newError(ErrChunkSave, "save", "failed to open spooled chunk", http.StatusInternalServerError, err)
	}
	_, writeErr := store.WriteAtomic(ctx, partRel, src, limits.MaxChunkSize)
	_ = src.Close()
	if writeErr != nil {
		return nil, writeErr
	}

	state.ReceivedBytes = newTotal
	state.ChunkCount = nextSeqIndex
	state.LastChunk = r.handler.ChunkIndex()

	if r.handler.IsLastChunk() {
		orderedPaths := make([]string, state.ChunkCount)
		for i := 1; i <= state.ChunkCount; i++ {
			p, pErr := layout.PartPathForKey(uploadKey, i)
			if pErr != nil {
				return nil, pErr
			}
			orderedPaths[i-1] = p
		}

		mergedSize, mergeErr := MergeStoredFiles(ctx, store, orderedPaths, mergedRel, limits.MaxTotalSize)
		if mergeErr != nil {
			return nil, mergeErr
		}
		if isContentRange && mergedSize != cr.Total {
			_ = store.Delete(ctx, mergedRel)
			return nil, newError(ErrInvalidContentRange, "save", fmt.Sprintf("merged file size %d does not match Content-Range total %d", mergedSize, cr.Total), http.StatusRequestedRangeNotSatisfiable, nil)
		}

		for _, p := range orderedPaths {
			_ = store.Delete(ctx, p)
		}
		_ = store.Delete(ctx, metaRel)
		_ = store.DeleteDirAll(ctx, uploadDirRel)

		return &SaveResult{
			finished: true,
			handler:  r.handler,
			cfg:      r.cfg,
			storage:  r.storage,
			chunk:    r.req.File,
			file: &SavedFile{
				originalName: r.req.File.OriginalName,
				contentType:  r.req.File.ContentType,
				size:         mergedSize,
				store:        store,
				relPath:      mergedRel,
				fullPath:     layout.FullPath(mergedRel),
			},
		}, nil
	}

	if err := saveSequentialState(ctx, store, metaRel, state); err != nil {
		return nil, err
	}

	return &SaveResult{
		finished: false,
		handler:  r.handler,
		cfg:      r.cfg,
		storage:  r.storage,
		chunk:    r.req.File,
	}, nil
}

func loadSequentialState(ctx context.Context, store Store, metaRel string) (sequentialState, error) {
	rc, err := store.Open(ctx, metaRel)
	if err != nil {
		return sequentialState{}, err
	}
	defer rc.Close()

	data, err := io.ReadAll(io.LimitReader(rc, 4096))
	if err != nil {
		return sequentialState{}, err
	}
	var st sequentialState
	if err := json.Unmarshal(data, &st); err != nil {
		return sequentialState{}, err
	}
	return st, nil
}

func saveSequentialState(ctx context.Context, store Store, metaRel string, st sequentialState) error {
	data, err := json.Marshal(st)
	if err != nil {
		return newError(ErrChunkSave, "state", "failed to encode sequential upload state", http.StatusInternalServerError, err)
	}
	_, err = store.WriteAtomic(ctx, metaRel, bytes.NewReader(data), 4096)
	return err
}

// ---------------------------------------------------------------------------
// Parallel chunk saving & atomic merge (Dropzone, Flow.js, Resumable.js)
// ---------------------------------------------------------------------------

func (r *FileReceiver) saveParallel(ctx context.Context) (*SaveResult, error) {
	uploadKey := r.handler.UploadKey()
	if err := ValidateStorageKey(uploadKey); err != nil {
		return nil, err
	}

	layout := r.storage.Layout()
	store := r.storage.Store()
	limits := r.cfg.Limits
	totalChunks := r.handler.TotalChunks()
	chunkIndex := r.handler.ChunkIndex()

	uploadDirRel, err := layout.DirectoryForKey(uploadKey)
	if err != nil {
		return nil, err
	}
	partRel, err := layout.PartPathForKey(uploadKey, chunkIndex)
	if err != nil {
		return nil, err
	}
	mergedRel, err := layout.MergedPathForKey(uploadKey)
	if err != nil {
		return nil, err
	}

	// Spool incoming chunk to temp file first so MaxChunkSize is enforced before
	// acquiring the upload lock (avoiding lock contention while reading slow clients).
	chunkTempPath, chunkSize, cleanupTemp, err := spoolChunkToTemp(ctx, r.req.File, limits.MaxChunkSize)
	if err != nil {
		return nil, err
	}
	defer cleanupTemp()

	// Phase 1: lock, check cumulative quota, commit part atomically, inspect count.
	unlock, err := store.Lock(ctx, uploadKey)
	if err != nil {
		return nil, err
	}

	// Check if another concurrent request already merged this upload.
	existingParts, listErr := listIndexedParts(ctx, store, uploadDirRel, totalChunks)
	if listErr != nil {
		unlock()
		return nil, listErr
	}
	if len(existingParts) == 0 {
		if _, statErr := store.Stat(ctx, mergedRel); statErr == nil {
			// Upload was already merged and cleaned up by another concurrent request.
			unlock()
			return nil, newError(ErrAlreadyMerged, "parallel-save", "upload has already been merged", http.StatusConflict, nil)
		}
	}

	// Enforce cumulative total size across all stored chunks for this upload BEFORE writing.
	var existingBytes int64
	for idx, m := range existingParts {
		if idx == chunkIndex {
			continue // replacing this chunk index on retry
		}
		if m.Size > limits.MaxTotalSize-existingBytes {
			unlock()
			return nil, newError(ErrTotalSizeExceeded, "parallel-save", fmt.Sprintf("accumulated upload size exceeds maximum %d bytes", limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
		}
		existingBytes += m.Size
	}
	if chunkSize > limits.MaxTotalSize-existingBytes {
		unlock()
		return nil, newError(ErrTotalSizeExceeded, "parallel-save", fmt.Sprintf("accumulated upload size exceeds maximum %d bytes", limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
	}

	// Atomically write this chunk part into the upload directory.
	src, err := os.Open(chunkTempPath)
	if err != nil {
		unlock()
		return nil, newError(ErrChunkSave, "parallel-save", "failed to open spooled chunk", http.StatusInternalServerError, err)
	}
	_, writeErr := store.WriteAtomic(ctx, partRel, src, limits.MaxChunkSize)
	_ = src.Close()
	if writeErr != nil {
		unlock()
		return nil, writeErr
	}

	existingParts[chunkIndex] = FileMeta{Path: partRel, Size: chunkSize}
	pct := computeParallelPercentage(len(existingParts), totalChunks)
	r.handler.SetPercentageDone(pct)

	r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.chunk-stored", uploadKey, len(existingParts), totalChunks)

	// Decide whether this request should merge now, poll, or return partial progress.
	shouldMerge := false
	needPoll := false
	if r.handler.RequiresFinalChunkOnLastChunk() {
		if r.handler.IsLastChunk() {
			if len(existingParts) == totalChunks {
				shouldMerge = true
			} else {
				needPoll = true
			}
		}
	} else {
		if len(existingParts) == totalChunks {
			shouldMerge = true
		}
	}

	if shouldMerge {
		saved, mergeErr := r.mergeParallelLocked(ctx, uploadKey, uploadDirRel, mergedRel, existingParts, totalChunks)
		unlock()
		if mergeErr != nil {
			return nil, mergeErr
		}
		return &SaveResult{
			finished: true,
			handler:  r.handler,
			cfg:      r.cfg,
			storage:  r.storage,
			chunk:    r.req.File,
			file:     saved,
		}, nil
	}

	unlock()

	if !needPoll {
		return &SaveResult{
			finished: false,
			handler:  r.handler,
			cfg:      r.cfg,
			storage:  r.storage,
			chunk:    r.req.File,
		}, nil
	}

	// Phase 2 (Flow.js / Resumable.js on last chunk when sibling requests are still in flight):
	// poll outside the lock up to ParallelPollTimeout so sibling chunks can commit.
	pollTimeout := r.cfg.ParallelPollTimeout
	pollInterval := r.cfg.ParallelPollInterval
	if pollInterval <= 0 {
		pollInterval = DefaultParallelPollInterval
	}
	deadline := time.Now().Add(pollTimeout)

	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		wait := min(pollInterval, remaining)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}

		unlock, err := store.Lock(ctx, uploadKey)
		if err != nil {
			return nil, err
		}
		parts, listErr := listIndexedParts(ctx, store, uploadDirRel, totalChunks)
		if listErr != nil {
			unlock()
			return nil, listErr
		}
		pct = computeParallelPercentage(len(parts), totalChunks)
		r.handler.SetPercentageDone(pct)
		r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.polling", uploadKey, len(parts), totalChunks)

		if len(parts) == totalChunks {
			saved, mergeErr := r.mergeParallelLocked(ctx, uploadKey, uploadDirRel, mergedRel, parts, totalChunks)
			unlock()
			if mergeErr != nil {
				return nil, mergeErr
			}
			return &SaveResult{
				finished: true,
				handler:  r.handler,
				cfg:      r.cfg,
				storage:  r.storage,
				chunk:    r.req.File,
				file:     saved,
			}, nil
		}
		unlock()
	}

	// Timed out waiting for missing chunks: fail closed instead of merging an incomplete file.
	r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.merge-missing-chunks", uploadKey, 0, totalChunks)
	return nil, newError(ErrMissingChunkFiles, "parallel-merge", "not all chunk files arrived before merge deadline", http.StatusConflict, nil)
}

func (r *FileReceiver) mergeParallelLocked(
	ctx context.Context,
	uploadKey string,
	uploadDirRel string,
	mergedRel string,
	parts map[int]FileMeta,
	totalChunks int,
) (*SavedFile, error) {
	if len(parts) < totalChunks {
		return nil, newError(ErrMissingChunkFiles, "parallel-merge", "missing chunk files for merge", http.StatusConflict, nil)
	}

	limits := r.cfg.Limits
	orderedPaths := make([]string, totalChunks)
	var expectedTotal int64
	for i := 1; i <= totalChunks; i++ {
		m, ok := parts[i]
		if !ok {
			return nil, newError(ErrMissingChunkFiles, "parallel-merge", fmt.Sprintf("missing chunk %d of %d", i, totalChunks), http.StatusConflict, nil)
		}
		if m.Size > limits.MaxTotalSize-expectedTotal {
			return nil, newError(ErrTotalSizeExceeded, "parallel-merge", fmt.Sprintf("merged size exceeds maximum %d bytes", limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
		}
		expectedTotal += m.Size
		orderedPaths[i-1] = m.Path
	}

	r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.merge-starting", uploadKey, totalChunks, totalChunks)

	// Stream chunks in exact numeric order 1..totalChunks into an atomic merged write.
	mergedSize, err := MergeStoredFiles(ctx, r.storage.Store(), orderedPaths, mergedRel, limits.MaxTotalSize)
	if err != nil {
		return nil, err
	}

	// Delete part files and upload directory after atomic rename succeeded.
	for _, p := range orderedPaths {
		_ = r.storage.Store().Delete(ctx, p)
	}
	_ = r.storage.Store().DeleteDirAll(ctx, uploadDirRel)

	r.handler.SetPercentageDone(100)
	r.logParallel(ctx, slog.LevelInfo, "chunk-upload.parallel.merge-finished", uploadKey, totalChunks, totalChunks)

	return &SavedFile{
		originalName: r.req.File.OriginalName,
		contentType:  r.req.File.ContentType,
		size:         mergedSize,
		store:        r.storage.Store(),
		relPath:      mergedRel,
		fullPath:     r.storage.Layout().FullPath(mergedRel),
	}, nil
}

func (r *FileReceiver) logParallel(ctx context.Context, level slog.Level, event, uploadKey string, found, total int) {
	if !r.cfg.LoggingEnabled {
		return
	}
	logger := r.cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Log(ctx, level, event,
		slog.String("handler", string(r.handler.Kind())),
		slog.String("upload_key", uploadKey),
		slog.Int("found_chunks", found),
		slog.Int("total_chunks", total),
		slog.Int("percentage_done", r.handler.PercentageDone()),
	)
}

// MergeStoredFiles streams sourcePaths from store in exact order and commits
// the concatenated output atomically to targetRel, enforcing maxTotalBytes.
// PHP equivalent: Pion\Laravel\ChunkUpload\FileMerger (hardened with atomic rename and size cap).
func MergeStoredFiles(ctx context.Context, store Store, sourcePaths []string, targetRel string, maxTotalBytes int64) (int64, error) {
	if len(sourcePaths) == 0 {
		return 0, newError(ErrMissingChunkFiles, "merge", "no source files to merge", http.StatusBadRequest, nil)
	}

	// Spool merged output to a temporary local file first so store.WriteAtomic
	// never holds more than one source file descriptor open at a time (crucial
	// when merging hundreds or thousands of chunks).
	tmp, err := os.CreateTemp("", "chunkupload-merge-*")
	if err != nil {
		return 0, newError(ErrChunkSave, "merge", "failed to create merge staging file", http.StatusInternalServerError, err)
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}()

	var total int64
	buf := make([]byte, 32*1024)
	for _, srcPath := range sourcePaths {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		rc, err := store.Open(ctx, srcPath)
		if err != nil {
			return 0, newError(ErrMissingChunkFiles, "merge", "failed to open chunk part during merge", http.StatusInternalServerError, err)
		}
		remaining := maxTotalBytes - total
		n, copyErr := io.CopyBuffer(tmp, io.LimitReader(rc, remaining+1), buf)
		_ = rc.Close()
		if copyErr != nil {
			return 0, newError(ErrChunkSave, "merge", "failed to read chunk part during merge", http.StatusInternalServerError, copyErr)
		}
		if n > remaining {
			return 0, newError(ErrTotalSizeExceeded, "merge", fmt.Sprintf("merged file exceeds maximum %d bytes", maxTotalBytes), http.StatusRequestEntityTooLarge, nil)
		}
		total += n
	}

	if err := tmp.Sync(); err != nil {
		return 0, newError(ErrChunkSave, "merge", "failed to flush merge staging file", http.StatusInternalServerError, err)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return 0, newError(ErrChunkSave, "merge", "failed to rewind merge staging file", http.StatusInternalServerError, err)
	}

	written, err := store.WriteAtomic(ctx, targetRel, tmp, maxTotalBytes)
	if err != nil {
		return 0, err
	}
	return written, nil
}

func listIndexedParts(ctx context.Context, store Store, uploadDirRel string, totalChunks int) (map[int]FileMeta, error) {
	metas, err := store.ListFiles(ctx, uploadDirRel, false)
	if err != nil {
		return nil, err
	}
	parts := make(map[int]FileMeta, len(metas))
	suffix := "." + ChunkExtension
	for _, m := range metas {
		base := path.Base(m.Path)
		if !strings.HasSuffix(base, suffix) {
			continue
		}
		stem := strings.TrimSuffix(base, suffix)
		if !isAllASCIIDigits(stem) {
			continue
		}
		idx, err := strconv.Atoi(stem)
		if err != nil || idx < 1 || idx > totalChunks {
			continue
		}
		parts[idx] = m
	}
	return parts, nil
}

func computeParallelPercentage(found, total int) int {
	if total <= 0 {
		return 0
	}
	pct := int(math.Floor(float64(found) / float64(total) * 100))
	if pct > 100 {
		return 100
	}
	if pct < 0 {
		return 0
	}
	return pct
}

func spoolChunkToTemp(ctx context.Context, chunk *UploadedChunk, maxChunkSize int64) (string, int64, func(), error) {
	noop := func() {}
	if chunk == nil || chunk.Open == nil {
		return "", 0, noop, newError(ErrMissingFile, "spool", "uploaded chunk is nil", http.StatusBadRequest, nil)
	}
	if chunk.Size > maxChunkSize {
		return "", 0, noop, newError(ErrChunkSizeExceeded, "spool", fmt.Sprintf("chunk size %d exceeds maximum %d", chunk.Size, maxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}

	rc, err := chunk.Open()
	if err != nil {
		return "", 0, noop, newError(ErrUploadFailed, "spool", "failed to open uploaded chunk", http.StatusBadRequest, err)
	}
	defer rc.Close()

	tmp, err := os.CreateTemp("", "chunkupload-part-*")
	if err != nil {
		return "", 0, noop, newError(ErrChunkSave, "spool", "failed to create temporary spool file", http.StatusInternalServerError, err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }

	written, copyErr := io.Copy(tmp, io.LimitReader(rc, maxChunkSize+1))
	if copyErr == nil {
		copyErr = ctx.Err()
	}
	closeErr := tmp.Close()
	if copyErr != nil {
		cleanup()
		if errors.Is(copyErr, context.Canceled) || errors.Is(copyErr, context.DeadlineExceeded) {
			return "", 0, noop, copyErr
		}
		return "", 0, noop, newError(ErrUploadFailed, "spool", "failed to read uploaded chunk", http.StatusBadRequest, copyErr)
	}
	if closeErr != nil {
		cleanup()
		return "", 0, noop, newError(ErrChunkSave, "spool", "failed to close temporary spool file", http.StatusInternalServerError, closeErr)
	}
	if written > maxChunkSize {
		cleanup()
		return "", 0, noop, newError(ErrChunkSizeExceeded, "spool", fmt.Sprintf("uploaded chunk exceeds maximum %d bytes", maxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}
	return tmpPath, written, cleanup, nil
}
