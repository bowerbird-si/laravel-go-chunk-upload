package chunkupload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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

// SavedFile represents an assembled upload (or a verified single-upload file).
type SavedFile struct {
	originalName string
	contentType  string
	size         int64
	store        Store
	relPath      string
	fullPath     string
	tempPath     string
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

// Size returns the verified assembled file size in bytes.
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
	if f.tempPath != "" {
		return os.Open(f.tempPath)
	}
	if f.store == nil || f.relPath == "" {
		return nil, newError(ErrMissingFile, "open", "saved file has no backing storage", http.StatusBadRequest, nil)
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

	limit := int64(-1)
	if maxBytes > 0 {
		limit = maxBytes
	}
	var buf bytes.Buffer
	_, exceeded, err := copyBounded(&buf, rc, limit)
	if err != nil {
		return nil, err
	}
	if exceeded {
		return nil, newError(ErrTotalSizeExceeded, "read", fmt.Sprintf("file exceeds read limit of %d bytes", maxBytes), http.StatusRequestEntityTooLarge, nil)
	}
	return buf.Bytes(), nil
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

// Remove deletes the assembled `.part` file from chunk storage (or temporary
// spool file for single uploads) once the application has moved or consumed it.
func (f *SavedFile) Remove(ctx context.Context) error {
	if f == nil {
		return nil
	}
	if f.tempPath != "" {
		err := os.Remove(f.tempPath)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if f.store == nil || f.relPath == "" {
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
	ownerID string
	hasOwn  bool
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

// WithOwnerID binds the upload storage key to an authenticated owner or tenant
// identifier (such as a user ID), preventing key collisions on sessionless or
// shared-NAT routes.
func WithOwnerID(ownerID string) ReceiverOption {
	return func(o *receiverOptions) {
		o.ownerID = ownerID
		o.hasOwn = true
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

	effectiveReq := req
	if ro.hasOwn && req != nil {
		copied := *req
		copied.OwnerID = ro.ownerID
		effectiveReq = &copied
	}

	r := &FileReceiver{
		req:     effectiveReq,
		storage: storage,
		factory: factory,
		cfg:     storage.Config(),
	}

	if !r.IsUploaded() {
		return r, nil
	}
	if !effectiveReq.File.IsValid() {
		return nil, newError(ErrUploadFailed, "receiver", "uploaded chunk is not valid", http.StatusBadRequest, effectiveReq.File.Err)
	}

	if ro.handler != nil {
		r.handler = ro.handler
	} else {
		h, err := factory.Detect(effectiveReq, effectiveReq.File.OriginalName, r.cfg)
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

	// Never let ANY present malformed or empty Content-Range header succeed on Receive(),
	// regardless of whether detection fell back to SingleUpload or matched another protocol.
	// HandlerFactory.DetectKind still preserves PHP's fallback fixture for detection calls.
	if r.req.HasHeader(HeaderContentRange) {
		if _, err := ParseContentRange(r.req.Header(HeaderContentRange)); err != nil {
			return nil, err
		}
	}

	limits := r.cfg.Limits
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	if err := r.handler.Validate(limits); err != nil {
		return nil, err
	}

	// Fast-fail declared chunk size before opening or reading the stream.
	if r.req.File.Size > limits.MaxChunkSize {
		return nil, newError(ErrChunkSizeExceeded, "receive", fmt.Sprintf("chunk size %d exceeds maximum %d", r.req.File.Size, limits.MaxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}

	// Single upload: always measure actual bytes through copyBounded instead of trusting metadata.
	if r.handler.Kind() == HandlerSingle {
		if r.req.File.Size > limits.MaxTotalSize {
			return nil, newError(ErrTotalSizeExceeded, "receive", fmt.Sprintf("upload size %d exceeds maximum %d", r.req.File.Size, limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
		}
		tmpPath, verifiedSize, _, _, err := spoolChunkToTemp(ctx, r.req.File, limits.MaxChunkSize)
		if err != nil {
			return nil, err
		}
		if verifiedSize > limits.MaxTotalSize {
			_ = os.Remove(tmpPath)
			return nil, newError(ErrTotalSizeExceeded, "receive", fmt.Sprintf("upload size %d exceeds maximum %d", verifiedSize, limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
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
				size:         verifiedSize,
				tempPath:     tmpPath,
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
// Persistent upload manifest (.state) shared by sequential & parallel flows
// ---------------------------------------------------------------------------

type uploadManifest struct {
	Version          int            `json:"version"`
	Generation       string         `json:"generation"`
	HandlerKind      HandlerKind    `json:"handler_kind"`
	TotalChunks      int            `json:"total_chunks"`
	HasDeclaredTotal bool           `json:"has_declared_total"`
	DeclaredTotal    int64          `json:"declared_total"`
	LastChunk        int            `json:"last_chunk"`
	ChunkCount       int            `json:"chunk_count"`
	ReceivedBytes    int64          `json:"received_bytes"`
	FirstChunkDigest string         `json:"first_chunk_digest,omitempty"`
	Parts            map[int]int64  `json:"parts,omitempty"`
	PartDigests      map[int]string `json:"part_digests,omitempty"`
	Completed        bool           `json:"completed"`
	CompletedAt      time.Time      `json:"completed_at,omitempty"`
	MergedPath       string         `json:"merged_path,omitempty"`
	FinalSize        int64          `json:"final_size,omitempty"`
}

// manifestByteBudget computes a bounded manifest size ceiling proportional to
// maxChunks so all configured uploads up to HardMaxChunks (100,000) fit cleanly.
func manifestByteBudget(maxChunks int) int64 {
	const minCap int64 = 256 << 10 // 256 KiB
	const maxCap int64 = 16 << 20  // 16 MiB (comfortably fits 100,000 parts + SHA-256 digests)
	if maxChunks <= 0 {
		return minCap
	}
	budget := int64(maxChunks)*160 + 4096
	if budget < minCap {
		return minCap
	}
	if budget > maxCap {
		return maxCap
	}
	return budget
}

func loadManifest(ctx context.Context, store Store, metaRel string, maxBytes int64) (uploadManifest, bool, error) {
	rc, err := store.Open(ctx, metaRel)
	if errors.Is(err, fs.ErrNotExist) {
		return uploadManifest{}, false, nil
	}
	if err != nil {
		return uploadManifest{}, false, newError(ErrChunkSave, "state", "failed to read upload state", http.StatusInternalServerError, err)
	}
	defer rc.Close()

	var buf bytes.Buffer
	_, exceeded, readErr := copyBounded(&buf, rc, maxBytes)
	if readErr != nil {
		return uploadManifest{}, false, newError(ErrChunkSave, "state", "failed to read upload state", http.StatusInternalServerError, readErr)
	}
	if exceeded {
		return uploadManifest{}, false, newError(ErrChunkSave, "state", "upload state exceeds maximum size", http.StatusInternalServerError, nil)
	}
	var st uploadManifest
	if err := json.Unmarshal(buf.Bytes(), &st); err != nil {
		return uploadManifest{}, false, newError(ErrChunkSave, "state", "upload state is corrupt", http.StatusInternalServerError, err)
	}
	if st.Parts == nil {
		st.Parts = make(map[int]int64)
	}
	if st.PartDigests == nil {
		st.PartDigests = make(map[int]string)
	}
	return st, true, nil
}

func saveManifest(ctx context.Context, store Store, metaRel string, st uploadManifest, maxBytes int64) error {
	st.Version = 1
	data, err := json.Marshal(st)
	if err != nil {
		return newError(ErrChunkSave, "state", "failed to encode upload state", http.StatusInternalServerError, err)
	}
	_, err = store.WriteAtomic(ctx, metaRel, bytes.NewReader(data), maxBytes)
	return err
}

// ---------------------------------------------------------------------------
// Sequential chunk saving (ContentRange, Plupload, simple-uploader, ng-file-upload)
// ---------------------------------------------------------------------------

func (r *FileReceiver) saveSequential(ctx context.Context) (*SaveResult, error) {
	uploadKey := r.handler.UploadKey()
	if err := ValidateStorageKey(uploadKey); err != nil {
		return nil, err
	}

	// Read incoming chunk into a bounded temp file BEFORE acquiring the lock.
	limits := r.cfg.Limits
	chunkTempPath, chunkSize, chunkDigest, cleanupTemp, err := spoolChunkToTemp(ctx, r.req.File, limits.MaxChunkSize)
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
	// For ng-file-upload, enforce exact _currentChunkSize match as well.
	if r.handler.Kind() == HandlerNgFileUpload {
		if declChunk, ok := r.handler.DeclaredChunkSize(); ok && chunkSize != declChunk {
			return nil, newError(ErrInvalidChunkParams, "save", fmt.Sprintf("chunk payload size %d does not match _currentChunkSize %d", chunkSize, declChunk), http.StatusBadRequest, nil)
		}
	}

	unlock, err := r.storage.Store().Lock(ctx, uploadKey)
	if err != nil {
		return nil, err
	}
	defer unlock()

	layout := r.storage.Layout()
	store := r.storage.Store()

	metaRel, err := layout.MetaPathForKey(uploadKey)
	if err != nil {
		return nil, err
	}

	declTotal, hasDeclTotal := r.handler.DeclaredTotalSize()
	manifestCap := manifestByteBudget(limits.MaxChunks)

	var state uploadManifest
	if r.handler.IsFirstChunk() {
		existing, exists, loadErr := loadManifest(ctx, store, metaRel, manifestCap)
		if loadErr != nil {
			return nil, loadErr
		}
		if exists {
			matchesMeta := existing.HandlerKind == r.handler.Kind() &&
				(!isContentRange || existing.DeclaredTotal == cr.Total) &&
				(isContentRange || (existing.TotalChunks == r.handler.TotalChunks() &&
					(!existing.HasDeclaredTotal || !hasDeclTotal || existing.DeclaredTotal == declTotal)))

			if existing.Completed {
				// Sequential protocols have no client upload UUID, so distinguish an
				// identical retry of the already-finished upload (ErrAlreadyMerged) from
				// a legitimate repeat upload of different file content (fresh immutable generation).
				if existing.FirstChunkDigest != "" && existing.FirstChunkDigest == chunkDigest && matchesMeta {
					return nil, newError(ErrAlreadyMerged, "save", "upload has already been merged", http.StatusConflict, nil)
				}
				// Start a brand-new generation; the previously returned SavedFile remains
				// untouched at its own immutable generation path.
			} else {
				if existing.HandlerKind != r.handler.Kind() {
					return nil, newError(ErrInvalidChunkParams, "save", "handler kind conflicts with active upload", http.StatusBadRequest, nil)
				}
				// Idempotently accept an identical retry of the first chunk regardless of
				// how many subsequent chunks have already been committed.
				firstDigest := existing.FirstChunkDigest
				if firstDigest == "" {
					firstDigest = existing.PartDigests[1]
				}
				if firstDigest != "" && firstDigest == chunkDigest && matchesMeta {
					return &SaveResult{
						finished: false,
						handler:  r.handler,
						cfg:      r.cfg,
						storage:  r.storage,
						chunk:    r.req.File,
					}, nil
				}
				// Only Plupload allows restarting an incomplete upload from chunk 0 with
				// new payload bytes (matching PHP's save-plupload-sequential-with-restart).
				// Remove only package-owned state and numbered parts, never arbitrary files.
				if r.handler.Kind() != HandlerChunksInRequest {
					if isContentRange {
						return nil, newError(ErrInvalidContentRange, "save", "conflicting offset-zero chunk for active upload", http.StatusRequestedRangeNotSatisfiable, nil)
					}
					return nil, newError(ErrInvalidChunkParams, "save", "conflicting first chunk for active upload", http.StatusBadRequest, nil)
				}
				for idx := range existing.Parts {
					if p, pErr := layout.PartPathForKey(uploadKey, idx); pErr == nil {
						_ = store.Delete(ctx, p)
					}
				}
				_ = store.Delete(ctx, metaRel)
			}
		}
		state = uploadManifest{
			Generation:       randomHex(8),
			HandlerKind:      r.handler.Kind(),
			TotalChunks:      r.handler.TotalChunks(),
			HasDeclaredTotal: hasDeclTotal,
			DeclaredTotal:    declTotal,
			FirstChunkDigest: chunkDigest,
			Parts:            make(map[int]int64),
			PartDigests:      make(map[int]string),
		}
		if isContentRange {
			state.HasDeclaredTotal = true
			state.DeclaredTotal = cr.Total
		}
	} else {
		var exists bool
		state, exists, err = loadManifest(ctx, store, metaRel, manifestCap)
		if err != nil {
			return nil, err
		}
		if !exists {
			if isContentRange {
				return nil, newError(ErrInvalidContentRange, "save", "received non-initial Content-Range without prior upload state", http.StatusRequestedRangeNotSatisfiable, nil)
			}
			return nil, newError(ErrInvalidChunkParams, "save", "received non-initial chunk without prior upload state", http.StatusBadRequest, nil)
		}
		if state.Completed {
			return nil, newError(ErrAlreadyMerged, "save", "upload has already been merged", http.StatusConflict, nil)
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
			if state.HasDeclaredTotal && hasDeclTotal && state.DeclaredTotal != declTotal {
				return nil, newError(ErrInvalidChunkParams, "save", "declared total size changed mid-upload", http.StatusBadRequest, nil)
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

	if r.handler.IsLastChunk() && state.HasDeclaredTotal && newTotal != state.DeclaredTotal {
		if isContentRange {
			return nil, newError(ErrInvalidContentRange, "save", fmt.Sprintf("final assembled size %d does not match Content-Range total %d", newTotal, state.DeclaredTotal), http.StatusRequestedRangeNotSatisfiable, nil)
		}
		return nil, newError(ErrInvalidChunkParams, "save", fmt.Sprintf("final assembled size %d does not match declared total %d", newTotal, state.DeclaredTotal), http.StatusBadRequest, nil)
	}

	mergedRel, err := layout.MergedGenerationPathForKey(uploadKey, state.Generation)
	if err != nil {
		return nil, err
	}

	// Fast path: single-chunk sequential upload (both first and last).
	if r.handler.IsFirstChunk() && r.handler.IsLastChunk() {
		src, openErr := os.Open(chunkTempPath)
		if openErr != nil {
			return nil, newError(ErrChunkSave, "save", "failed to open spooled chunk", http.StatusInternalServerError, openErr)
		}
		_, writeErr := store.WriteAtomic(ctx, mergedRel, src, limits.MaxTotalSize)
		_ = src.Close()
		if writeErr != nil {
			return nil, writeErr
		}
		state.ReceivedBytes = newTotal
		state.ChunkCount = 1
		state.LastChunk = r.handler.ChunkIndex()
		state.PartDigests[1] = chunkDigest
		state.Completed = true
		state.CompletedAt = r.storage.now().UTC()
		state.MergedPath = mergedRel
		state.FinalSize = newTotal
		if err := saveManifest(ctx, store, metaRel, state, manifestCap); err != nil {
			_ = store.Delete(ctx, mergedRel)
			return nil, err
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
	state.Parts[nextSeqIndex] = chunkSize
	state.PartDigests[nextSeqIndex] = chunkDigest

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
		if state.HasDeclaredTotal && mergedSize != state.DeclaredTotal {
			_ = store.Delete(ctx, mergedRel)
			if isContentRange {
				return nil, newError(ErrInvalidContentRange, "save", fmt.Sprintf("merged file size %d does not match Content-Range total %d", mergedSize, state.DeclaredTotal), http.StatusRequestedRangeNotSatisfiable, nil)
			}
			return nil, newError(ErrInvalidChunkParams, "save", fmt.Sprintf("merged file size %d does not match declared total %d", mergedSize, state.DeclaredTotal), http.StatusBadRequest, nil)
		}

		// Record completion BEFORE removing part files so replays see Completed=true.
		state.Completed = true
		state.CompletedAt = r.storage.now().UTC()
		state.MergedPath = mergedRel
		state.FinalSize = mergedSize
		state.Parts = nil
		state.PartDigests = nil
		if err := saveManifest(ctx, store, metaRel, state, manifestCap); err != nil {
			_ = store.Delete(ctx, mergedRel)
			return nil, err
		}
		for _, p := range orderedPaths {
			_ = store.Delete(ctx, p)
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
				size:         mergedSize,
				store:        store,
				relPath:      mergedRel,
				fullPath:     layout.FullPath(mergedRel),
			},
		}, nil
	}

	if err := saveManifest(ctx, store, metaRel, state, manifestCap); err != nil {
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
	declTotal, hasDeclTotal := r.handler.DeclaredTotalSize()

	uploadDirRel, err := layout.DirectoryForKey(uploadKey)
	if err != nil {
		return nil, err
	}
	metaRel, err := layout.MetaPathForKey(uploadKey)
	if err != nil {
		return nil, err
	}
	partRel, err := layout.PartPathForKey(uploadKey, chunkIndex)
	if err != nil {
		return nil, err
	}

	// Spool incoming chunk to temp file BEFORE acquiring the upload lock.
	chunkTempPath, chunkSize, chunkDigest, cleanupTemp, err := spoolChunkToTemp(ctx, r.req.File, limits.MaxChunkSize)
	if err != nil {
		return nil, err
	}
	// Ensure temp file is always cleaned up on error paths; we also release it early once committed.
	tempCleaned := false
	releaseTemp := func() {
		if !tempCleaned {
			tempCleaned = true
			cleanupTemp()
		}
	}
	defer releaseTemp()

	// Phase 1: acquire upload lock, load/validate immutable manifest, check quotas, commit part.
	unlock, err := store.Lock(ctx, uploadKey)
	if err != nil {
		return nil, err
	}

	manifestCap := manifestByteBudget(limits.MaxChunks)
	state, exists, err := loadManifest(ctx, store, metaRel, manifestCap)
	if err != nil {
		unlock()
		return nil, err
	}

	if exists {
		if state.Completed {
			unlock()
			return nil, newError(ErrAlreadyMerged, "parallel-save", "upload has already been merged", http.StatusConflict, nil)
		}
		if state.HandlerKind != r.handler.Kind() {
			unlock()
			return nil, newError(ErrInvalidChunkParams, "parallel-save", "handler kind changed mid-upload", http.StatusBadRequest, nil)
		}
		if state.TotalChunks != totalChunks {
			unlock()
			return nil, newError(ErrInvalidChunkParams, "parallel-save", fmt.Sprintf("total chunks changed from %d to %d mid-upload", state.TotalChunks, totalChunks), http.StatusBadRequest, nil)
		}
		if hasDeclTotal {
			if state.HasDeclaredTotal && state.DeclaredTotal != declTotal {
				unlock()
				return nil, newError(ErrInvalidChunkParams, "parallel-save", "declared total size changed mid-upload", http.StatusBadRequest, nil)
			}
			if !state.HasDeclaredTotal {
				state.HasDeclaredTotal = true
				state.DeclaredTotal = declTotal
			}
		}
	} else {
		state = uploadManifest{
			Generation:       randomHex(8),
			HandlerKind:      r.handler.Kind(),
			TotalChunks:      totalChunks,
			HasDeclaredTotal: hasDeclTotal,
			DeclaredTotal:    declTotal,
			Parts:            make(map[int]int64),
			PartDigests:      make(map[int]string),
		}
	}

	// The manifest is authoritative for merge eligibility. Remove any unmanifested
	// numbered part files left behind by an interrupted write so unverified bytes
	// can neither bypass quotas nor enter a merge.
	diskParts, listErr := listAllPartsUnfiltered(ctx, store, uploadDirRel)
	if listErr != nil {
		unlock()
		return nil, listErr
	}
	for idx, m := range diskParts {
		if _, manifested := state.Parts[idx]; !manifested {
			_ = store.Delete(ctx, m.Path)
		}
	}

	var existingBytes int64
	for idx, sz := range state.Parts {
		if idx == chunkIndex {
			continue // replacing or restoring this chunk index on retry
		}
		if sz > limits.MaxTotalSize-existingBytes {
			unlock()
			return nil, newError(ErrTotalSizeExceeded, "parallel-save", fmt.Sprintf("accumulated upload size exceeds maximum %d bytes", limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
		}
		existingBytes += sz
	}
	if chunkSize > limits.MaxTotalSize-existingBytes {
		unlock()
		return nil, newError(ErrTotalSizeExceeded, "parallel-save", fmt.Sprintf("accumulated upload size exceeds maximum %d bytes", limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
	}

	// Reject conflicting replacement of an already-committed part; allow identical
	// retries idempotently, restoring the part file on disk if it was cleaned up.
	skipDiskWrite := false
	if prevDigest, existed := state.PartDigests[chunkIndex]; existed && prevDigest != "" {
		if prevDigest != chunkDigest {
			unlock()
			return nil, newError(ErrInvalidChunkParams, "parallel-save", fmt.Sprintf("conflicting payload for already-stored chunk %d", chunkIndex), http.StatusConflict, nil)
		}
		if _, statErr := store.Stat(ctx, partRel); statErr == nil {
			skipDiskWrite = true
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			unlock()
			return nil, newError(ErrChunkSave, "parallel-save", "failed to inspect existing chunk part", http.StatusInternalServerError, statErr)
		}
	}

	if !skipDiskWrite {
		// Atomically write (or restore) this chunk part into the upload directory.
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
	}
	// Release incoming spool temp file immediately now that the part is safely committed.
	releaseTemp()

	state.Parts[chunkIndex] = chunkSize
	state.PartDigests[chunkIndex] = chunkDigest
	state.ReceivedBytes = existingBytes + chunkSize
	if !skipDiskWrite {
		if err := saveManifest(ctx, store, metaRel, state, manifestCap); err != nil {
			_ = store.Delete(ctx, partRel)
			unlock()
			return nil, err
		}
	}

	foundCount := countValidParts(state.Parts, state.TotalChunks)
	pct := computeParallelPercentage(foundCount, state.TotalChunks)
	r.handler.SetPercentageDone(pct)

	r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.chunk-stored", uploadKey, foundCount, state.TotalChunks)

	shouldMerge := false
	needPoll := false
	if r.handler.RequiresFinalChunkOnLastChunk() {
		if r.handler.IsLastChunk() {
			if foundCount == state.TotalChunks {
				shouldMerge = true
			} else {
				needPoll = true
			}
		}
	} else {
		if foundCount == state.TotalChunks {
			shouldMerge = true
		}
	}

	if shouldMerge {
		saved, mergeErr := r.mergeParallelLocked(ctx, uploadKey, metaRel, state)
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

	// Phase 2 (Flow.js / Resumable.js on final chunk when sibling chunks are still in flight):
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
			// Roll back uncommitted final part on cancellation so a retry can still finish cleanly.
			r.rollbackTimedOutFinalPart(context.Background(), uploadKey, metaRel, partRel, chunkIndex)
			return nil, ctx.Err()
		case <-timer.C:
		}

		unlock, err := store.Lock(ctx, uploadKey)
		if err != nil {
			// Roll back uncommitted final part if polling lock acquisition was cancelled or failed.
			r.rollbackTimedOutFinalPart(context.Background(), uploadKey, metaRel, partRel, chunkIndex)
			return nil, err
		}
		curState, curExists, loadErr := loadManifest(ctx, store, metaRel, manifestCap)
		if loadErr != nil {
			unlock()
			return nil, loadErr
		}
		if !curExists {
			unlock()
			return nil, newError(ErrMissingChunkFiles, "parallel-merge", "upload state disappeared during merge polling", http.StatusConflict, nil)
		}
		if curState.Completed {
			unlock()
			return nil, newError(ErrAlreadyMerged, "parallel-merge", "upload was already merged concurrently", http.StatusConflict, nil)
		}

		found := countValidParts(curState.Parts, curState.TotalChunks)
		pct = computeParallelPercentage(found, curState.TotalChunks)
		r.handler.SetPercentageDone(pct)
		r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.polling", uploadKey, found, curState.TotalChunks)

		if found == curState.TotalChunks {
			saved, mergeErr := r.mergeParallelLocked(ctx, uploadKey, metaRel, curState)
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

	// Timed out waiting for missing sibling chunks: roll back the final chunk part
	// so HasChunk(lastChunk) returns false and the client cleanly retries and merges
	// after the missing sibling chunks arrive.
	r.rollbackTimedOutFinalPart(ctx, uploadKey, metaRel, partRel, chunkIndex)
	r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.merge-missing-chunks", uploadKey, 0, totalChunks)
	return nil, newError(ErrMissingChunkFiles, "parallel-merge", "not all chunk files arrived before merge deadline", http.StatusConflict, nil)
}

func (r *FileReceiver) rollbackTimedOutFinalPart(_ context.Context, uploadKey, metaRel, partRel string, chunkIndex int) {
	rollbackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := r.storage.Store()
	unlock, err := store.Lock(rollbackCtx, uploadKey)
	if err != nil {
		return
	}
	defer unlock()

	capBytes := manifestByteBudget(r.cfg.Limits.MaxChunks)
	st, exists, err := loadManifest(rollbackCtx, store, metaRel, capBytes)
	if err != nil || !exists || st.Completed {
		return
	}
	if sz, ok := st.Parts[chunkIndex]; ok {
		delete(st.Parts, chunkIndex)
		delete(st.PartDigests, chunkIndex)
		st.ReceivedBytes -= sz
		if st.ReceivedBytes < 0 {
			st.ReceivedBytes = 0
		}
		_ = store.Delete(rollbackCtx, partRel)
		_ = saveManifest(rollbackCtx, store, metaRel, st, capBytes)
	}
}

func (r *FileReceiver) mergeParallelLocked(
	ctx context.Context,
	uploadKey string,
	metaRel string,
	state uploadManifest,
) (*SavedFile, error) {
	totalChunks := state.TotalChunks
	if len(state.Parts) != totalChunks {
		return nil, newError(ErrMissingChunkFiles, "parallel-merge", "missing or unexpected chunk parts for merge", http.StatusConflict, nil)
	}

	layout := r.storage.Layout()
	store := r.storage.Store()
	limits := r.cfg.Limits

	orderedPaths := make([]string, totalChunks)
	var expectedTotal int64
	for i := 1; i <= totalChunks; i++ {
		if _, ok := state.Parts[i]; !ok {
			return nil, newError(ErrMissingChunkFiles, "parallel-merge", fmt.Sprintf("missing chunk %d of %d", i, totalChunks), http.StatusConflict, nil)
		}
		p, err := layout.PartPathForKey(uploadKey, i)
		if err != nil {
			return nil, err
		}
		meta, statErr := store.Stat(ctx, p)
		if statErr != nil {
			return nil, newError(ErrMissingChunkFiles, "parallel-merge", fmt.Sprintf("chunk %d of %d is missing on disk", i, totalChunks), http.StatusConflict, statErr)
		}
		if meta.Size > limits.MaxTotalSize-expectedTotal {
			return nil, newError(ErrTotalSizeExceeded, "parallel-merge", fmt.Sprintf("merged size exceeds maximum %d bytes", limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
		}
		expectedTotal += meta.Size
		orderedPaths[i-1] = p
	}

	if state.HasDeclaredTotal && expectedTotal != state.DeclaredTotal {
		return nil, newError(ErrInvalidChunkParams, "parallel-merge", fmt.Sprintf("assembled size %d does not match declared total %d", expectedTotal, state.DeclaredTotal), http.StatusBadRequest, nil)
	}

	mergedRel, err := layout.MergedGenerationPathForKey(uploadKey, state.Generation)
	if err != nil {
		return nil, err
	}

	r.logParallel(ctx, slog.LevelDebug, "chunk-upload.parallel.merge-starting", uploadKey, totalChunks, totalChunks)

	mergedSize, err := MergeStoredFiles(ctx, store, orderedPaths, mergedRel, limits.MaxTotalSize)
	if err != nil {
		return nil, err
	}
	if state.HasDeclaredTotal && mergedSize != state.DeclaredTotal {
		_ = store.Delete(ctx, mergedRel)
		return nil, newError(ErrInvalidChunkParams, "parallel-merge", fmt.Sprintf("merged size %d does not match declared total %d", mergedSize, state.DeclaredTotal), http.StatusBadRequest, nil)
	}

	// Persist immutable Completed=true state BEFORE deleting individual chunk parts
	// so replays after merge (and even after Store removes mergedRel) fail closed with ErrAlreadyMerged.
	state.Completed = true
	state.CompletedAt = r.storage.now().UTC()
	state.MergedPath = mergedRel
	state.FinalSize = mergedSize
	state.Parts = nil
	state.PartDigests = nil
	if err := saveManifest(ctx, store, metaRel, state, manifestByteBudget(limits.MaxChunks)); err != nil {
		_ = store.Delete(ctx, mergedRel)
		return nil, err
	}

	for _, p := range orderedPaths {
		_ = store.Delete(ctx, p)
	}

	r.handler.SetPercentageDone(100)
	r.logParallel(ctx, slog.LevelInfo, "chunk-upload.parallel.merge-finished", uploadKey, totalChunks, totalChunks)

	return &SavedFile{
		originalName: r.req.File.OriginalName,
		contentType:  r.req.File.ContentType,
		size:         mergedSize,
		store:        store,
		relPath:      mergedRel,
		fullPath:     layout.FullPath(mergedRel),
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
// the concatenated output atomically to targetRel, enforcing maxTotalBytes
// without integer overflow.
// PHP equivalent: Pion\Laravel\ChunkUpload\FileMerger (hardened with atomic rename and size cap).
func MergeStoredFiles(ctx context.Context, store Store, sourcePaths []string, targetRel string, maxTotalBytes int64) (int64, error) {
	if len(sourcePaths) == 0 {
		return 0, newError(ErrMissingChunkFiles, "merge", "no source files to merge", http.StatusBadRequest, nil)
	}
	if maxTotalBytes <= 0 || maxTotalBytes > HardMaxByteLimit {
		return 0, newError(ErrInvalidConfig, "merge", "maxTotalBytes is out of safe bounds", http.StatusInternalServerError, nil)
	}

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
	for _, srcPath := range sourcePaths {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		rc, err := store.Open(ctx, srcPath)
		if err != nil {
			return 0, newError(ErrMissingChunkFiles, "merge", "failed to open chunk part during merge", http.StatusInternalServerError, err)
		}
		remaining := maxTotalBytes - total
		n, exceeded, copyErr := copyBounded(tmp, rc, remaining)
		_ = rc.Close()
		if copyErr != nil {
			return 0, newError(ErrChunkSave, "merge", "failed to read chunk part during merge", http.StatusInternalServerError, copyErr)
		}
		if exceeded {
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

func listAllPartsUnfiltered(ctx context.Context, store Store, uploadDirRel string) (map[int]FileMeta, error) {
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
		if err != nil || idx < 1 || idx > HardMaxChunks {
			continue
		}
		parts[idx] = m
	}
	return parts, nil
}

func countValidParts(parts map[int]int64, totalChunks int) int {
	count := 0
	for i := 1; i <= totalChunks; i++ {
		if _, ok := parts[i]; ok {
			count++
		}
	}
	return count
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

func spoolChunkToTemp(ctx context.Context, chunk *UploadedChunk, maxChunkSize int64) (string, int64, string, func(), error) {
	noop := func() {}
	if chunk == nil || chunk.Open == nil {
		return "", 0, "", noop, newError(ErrMissingFile, "spool", "uploaded chunk is nil", http.StatusBadRequest, nil)
	}
	if maxChunkSize <= 0 || maxChunkSize > HardMaxByteLimit {
		return "", 0, "", noop, newError(ErrInvalidConfig, "spool", "maxChunkSize is out of safe bounds", http.StatusInternalServerError, nil)
	}
	if chunk.Size > maxChunkSize {
		return "", 0, "", noop, newError(ErrChunkSizeExceeded, "spool", fmt.Sprintf("chunk size %d exceeds maximum %d", chunk.Size, maxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}

	rc, err := chunk.Open()
	if err != nil {
		return "", 0, "", noop, newError(ErrUploadFailed, "spool", "failed to open uploaded chunk", http.StatusBadRequest, err)
	}
	defer rc.Close()

	tmp, err := os.CreateTemp("", "chunkupload-part-*")
	if err != nil {
		return "", 0, "", noop, newError(ErrChunkSave, "spool", "failed to create temporary spool file", http.StatusInternalServerError, err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }

	hasher := sha256.New()
	written, exceeded, copyErr := copyBounded(io.MultiWriter(tmp, hasher), rc, maxChunkSize)
	if copyErr == nil {
		copyErr = ctx.Err()
	}
	closeErr := tmp.Close()
	if copyErr != nil {
		cleanup()
		if errors.Is(copyErr, context.Canceled) || errors.Is(copyErr, context.DeadlineExceeded) {
			return "", 0, "", noop, copyErr
		}
		return "", 0, "", noop, newError(ErrUploadFailed, "spool", "failed to read uploaded chunk", http.StatusBadRequest, copyErr)
	}
	if closeErr != nil {
		cleanup()
		return "", 0, "", noop, newError(ErrChunkSave, "spool", "failed to close temporary spool file", http.StatusInternalServerError, closeErr)
	}
	if exceeded {
		cleanup()
		return "", 0, "", noop, newError(ErrChunkSizeExceeded, "spool", fmt.Sprintf("uploaded chunk exceeds maximum %d bytes", maxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}
	return tmpPath, written, hex.EncodeToString(hasher.Sum(nil)), cleanup, nil
}
