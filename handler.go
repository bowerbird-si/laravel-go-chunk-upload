package chunkupload

import (
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// HandlerKind identifies one of the built-in or custom upload handlers.
type HandlerKind string

const (
	// HandlerContentRange handles RFC 7233 Content-Range uploads (Blueimp / jQuery-File-Upload).
	HandlerContentRange HandlerKind = "content-range"
	// HandlerChunksInRequest handles 0-indexed chunk/chunks uploads (Plupload).
	HandlerChunksInRequest HandlerKind = "chunks-in-request"
	// HandlerFlowJS handles parallel Flow.js (ng-flow) uploads.
	HandlerFlowJS HandlerKind = "flow-js"
	// HandlerResumableJS handles parallel Resumable.js uploads.
	HandlerResumableJS HandlerKind = "resumable-js"
	// HandlerDropZone handles parallel Dropzone.js uploads.
	HandlerDropZone HandlerKind = "dropzone"
	// HandlerChunksInRequestSimple handles 1-indexed chunkNumber/totalChunks uploads (simple-uploader).
	HandlerChunksInRequestSimple HandlerKind = "chunks-in-request-simple"
	// HandlerNgFileUpload handles ng-file-upload chunked uploads.
	HandlerNgFileUpload HandlerKind = "ng-file-upload"
	// HandlerSingle handles standard single-request (non-chunked) uploads.
	HandlerSingle HandlerKind = "single"
)

// Parameter and header keys matching pion/laravel-chunk-upload handler constants.
const (
	HeaderContentRange = "content-range"

	ParamChunkNumber = "chunk"
	ParamAllChunks   = "chunks"

	ParamSimpleChunkNumber = "chunkNumber"
	ParamSimpleTotalChunks = "totalChunks"

	ParamDropZoneUUID        = "dzuuid"
	ParamDropZoneChunkIndex  = "dzchunkindex"
	ParamDropZoneFileSize    = "dztotalfilesize"
	ParamDropZoneChunkSize   = "dzchunksize"
	ParamDropZoneTotalChunks = "dztotalchunkcount"
	ParamDropZoneChunkOffset = "dzchunkbyteoffset"

	ParamFlowUUID             = "flowIdentifier"
	ParamFlowChunkNumber      = "flowChunkNumber"
	ParamFlowTotalChunks      = "flowTotalChunks"
	ParamFlowChunkSize        = "flowChunkSize"
	ParamFlowCurrentChunkSize = "flowCurrentChunkSize"
	ParamFlowTotalSize        = "flowTotalSize"

	ParamResumableUUID             = "resumableIdentifier"
	ParamResumableChunkNumber      = "resumableChunkNumber"
	ParamResumableTotalChunks      = "resumableTotalChunks"
	ParamResumableChunkSize        = "resumableChunkSize"
	ParamResumableCurrentChunkSize = "resumableCurrentChunkSize"
	ParamResumableTotalSize        = "resumableTotalSize"

	ParamNgChunkNumber      = "_chunkNumber"
	ParamNgTotalSize        = "_totalSize"
	ParamNgChunkSize        = "_chunkSize"
	ParamNgCurrentChunkSize = "_currentChunkSize"
)

// Handler detects and tracks chunk upload progress for a specific frontend
// protocol.
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\AbstractHandler.
type Handler interface {
	// Kind returns the handler identifier.
	Kind() HandlerKind
	// ID returns the short handler prefix used in PHP chunk names ("cr", "cnr", "fjs", "rjs", "dz", "single").
	ID() string
	// IsChunkedUpload reports whether the request represents a multi-chunk upload.
	IsChunkedUpload() bool
	// IsFirstChunk reports whether this request carries the first chunk.
	IsFirstChunk() bool
	// IsLastChunk reports whether this request carries the final chunk by index or byte offset.
	IsLastChunk() bool
	// IsParallel reports whether chunks may arrive out of order and concurrently (ParallelSave).
	IsParallel() bool
	// RequiresFinalChunkOnLastChunk reports whether the frontend requires the final response
	// on the last chunk request (true for Flow.js/Resumable.js, false for Dropzone).
	RequiresFinalChunkOnLastChunk() bool
	// PercentageDone returns upload completion percentage in the range 0..100.
	PercentageDone() int
	// SetPercentageDone updates completion percentage (used by parallel saves).
	SetPercentageDone(pct int)
	// ChunkFileName returns the logical PHP-compatible chunk file name, or "" for single uploads.
	ChunkFileName() string
	// UploadKey returns the 64-character lowercase hex SHA-256 storage key for this upload.
	// Returns "" for single uploads.
	UploadKey() string
	// ChunkIndex returns the 1-based chunk index for indexed handlers, or 0 for ContentRange/Single.
	ChunkIndex() int
	// TotalChunks returns the total chunk count for indexed handlers, or 0 for ContentRange/Single.
	TotalChunks() int
	// ContentRange returns the validated RFC 7233 range for ContentRange uploads.
	ContentRange() (ContentRange, bool)
	// DeclaredTotalSize returns the client-declared total byte size, if any.
	DeclaredTotalSize() (int64, bool)
	// DeclaredChunkSize returns the client-declared current chunk byte size, if any.
	DeclaredChunkSize() (int64, bool)
	// Validate checks handler-specific invariants and quotas against limits before any write.
	Validate(limits Limits) error
}

// HandlerRegistration pairs a request detector with a handler constructor for
// [HandlerFactory].
type HandlerRegistration struct {
	// Kind identifies the handler.
	Kind HandlerKind
	// CanBeUsed reports whether this handler should handle req.
	// Returning a non-nil error halts detection and surfaces that error immediately
	// (matching PHP ContentRangeUploadHandler and NgFileUploadHandler exceptions).
	CanBeUsed func(req *Request) (bool, error)
	// New constructs a handler instance for req, originalName, and cfg.
	New func(req *Request, originalName string, cfg Config) (Handler, error)
}

// HandlerFactory detects the appropriate [Handler] for an incoming [Request].
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\HandlerFactory.
type HandlerFactory struct {
	handlers []HandlerRegistration
	fallback HandlerRegistration
}

// DefaultHandlerFactory returns a fresh [HandlerFactory] configured with the
// seven built-in chunk handlers in PHP's exact detection order, plus
// [SingleHandler] as fallback:
//
//  1. ContentRangeUploadHandler
//  2. ChunksInRequestUploadHandler (Plupload)
//  3. FlowJSUploadHandler
//  4. ResumableJSUploadHandler
//  5. DropZoneUploadHandler
//  6. ChunksInRequestSimpleUploadHandler (simple-uploader)
//  7. NgFileUploadHandler
//  8. Fallback: SingleUploadHandler
func DefaultHandlerFactory() *HandlerFactory {
	return &HandlerFactory{
		handlers: []HandlerRegistration{
			ContentRangeRegistration(),
			ChunksInRequestRegistration(),
			FlowJSRegistration(),
			ResumableJSRegistration(),
			DropZoneRegistration(),
			ChunksInRequestSimpleRegistration(),
			NgFileUploadRegistration(),
		},
		fallback: SingleRegistration(),
	}
}

// Clone returns an independent copy of f.
func (f *HandlerFactory) Clone() *HandlerFactory {
	if f == nil {
		return DefaultHandlerFactory()
	}
	return &HandlerFactory{
		handlers: slices.Clone(f.handlers),
		fallback: f.fallback,
	}
}

// Register appends a custom handler registration to the detection list.
// PHP equivalent: HandlerFactory::register($handlerClass).
func (f *HandlerFactory) Register(reg HandlerRegistration) {
	if f == nil || reg.CanBeUsed == nil || reg.New == nil {
		return
	}
	f.handlers = append(f.handlers, reg)
}

// SetHandlers replaces the detection list with handlers.
// PHP equivalent: HandlerFactory::setHandlers($handlers).
func (f *HandlerFactory) SetHandlers(handlers []HandlerRegistration) {
	if f == nil {
		return
	}
	f.handlers = slices.Clone(handlers)
}

// Handlers returns a copy of the registered handler kinds in detection order.
// PHP equivalent: HandlerFactory::getHandlers().
func (f *HandlerFactory) Handlers() []HandlerKind {
	if f == nil {
		return nil
	}
	out := make([]HandlerKind, len(f.handlers))
	for i, h := range f.handlers {
		out[i] = h.Kind
	}
	return out
}

// SetFallback sets the fallback handler used when no chunk handler matches.
// PHP equivalent: HandlerFactory::setFallbackHandler($fallbackHandler).
func (f *HandlerFactory) SetFallback(reg HandlerRegistration) {
	if f == nil || reg.New == nil {
		return
	}
	f.fallback = reg
}

// DetectKind returns the [HandlerKind] that matches req, or the fallback kind.
// PHP equivalent: HandlerFactory::classFromRequest($request).
func (f *HandlerFactory) DetectKind(req *Request) (HandlerKind, error) {
	reg, err := f.detectRegistration(req)
	if err != nil {
		return "", err
	}
	return reg.Kind, nil
}

// Detect matches req against the registered handlers and constructs the
// matching [Handler].
func (f *HandlerFactory) Detect(req *Request, originalName string, cfg Config) (Handler, error) {
	reg, err := f.detectRegistration(req)
	if err != nil {
		return nil, err
	}
	return reg.New(req, originalName, cfg)
}

func (f *HandlerFactory) detectRegistration(req *Request) (HandlerRegistration, error) {
	if f == nil {
		f = DefaultHandlerFactory()
	}
	for _, h := range f.handlers {
		if h.CanBeUsed == nil || h.New == nil {
			continue
		}
		ok, err := h.CanBeUsed(req)
		if err != nil {
			return HandlerRegistration{}, err
		}
		if ok {
			return h, nil
		}
	}
	if f.fallback.New != nil {
		return f.fallback, nil
	}
	return SingleRegistration(), nil
}

// RegistrationByKind returns the built-in [HandlerRegistration] for kind, or
// false if kind is unknown.
func RegistrationByKind(kind HandlerKind) (HandlerRegistration, bool) {
	switch kind {
	case HandlerContentRange:
		return ContentRangeRegistration(), true
	case HandlerChunksInRequest:
		return ChunksInRequestRegistration(), true
	case HandlerFlowJS:
		return FlowJSRegistration(), true
	case HandlerResumableJS:
		return ResumableJSRegistration(), true
	case HandlerDropZone:
		return DropZoneRegistration(), true
	case HandlerChunksInRequestSimple:
		return ChunksInRequestSimpleRegistration(), true
	case HandlerNgFileUpload:
		return NgFileUploadRegistration(), true
	case HandlerSingle:
		return SingleRegistration(), true
	default:
		return HandlerRegistration{}, false
	}
}

// SaveResponse represents the JSON payload returned to JavaScript upload
// libraries after receiving a chunk or final upload.
type SaveResponse struct {
	// Status indicates that the chunk or upload was accepted.
	Status bool `json:"status"`
	// Done is the completion percentage (0..100).
	Done int `json:"done"`
	// Files is populated for Blueimp/jQuery-File-Upload (Content-Range) completed uploads.
	Files []FileResponse `json:"files,omitempty"`
}

// FileResponse describes a completed file entry in a Blueimp/jQuery-File-Upload response.
type FileResponse struct {
	// Name is the client original filename (sanitized of control characters and path separators).
	Name string `json:"name"`
	// Size is the assembled file size in bytes.
	Size int64 `json:"size"`
	// Type is the MIME type if known.
	Type string `json:"type,omitempty"`
}

// ---------------------------------------------------------------------------
// 1. ContentRangeUploadHandler (Blueimp / jQuery-File-Upload / RFC 7233)
// ---------------------------------------------------------------------------

// ContentRangeHandler parses RFC 7233 Content-Range headers (`bytes start-end/total`).
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\ContentRangeUploadHandler.
type ContentRangeHandler struct {
	req          *Request
	originalName string
	cfg          Config
	chunked      bool
	cr           ContentRange
}

// ContentRangeRegistration returns the [HandlerRegistration] for [ContentRangeHandler].
func ContentRangeRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerContentRange,
		CanBeUsed: func(req *Request) (bool, error) {
			_, matched, err := matchContentRange(req.Header(HeaderContentRange))
			if err != nil {
				return false, err
			}
			return matched, nil
		},
		New: func(req *Request, originalName string, cfg Config) (Handler, error) {
			return NewContentRangeHandler(req, originalName, cfg)
		},
	}
}

// NewContentRangeHandler creates a [ContentRangeHandler] from req.
func NewContentRangeHandler(req *Request, originalName string, cfg Config) (*ContentRangeHandler, error) {
	h := &ContentRangeHandler{
		req:          req,
		originalName: originalName,
		cfg:          cfg,
	}
	cr, matched, err := matchContentRange(req.Header(HeaderContentRange))
	if err != nil {
		return nil, err
	}
	if matched {
		h.chunked = true
		h.cr = cr
	}
	return h, nil
}

// Kind implements [Handler].
func (h *ContentRangeHandler) Kind() HandlerKind { return HandlerContentRange }

// ID implements [Handler].
func (h *ContentRangeHandler) ID() string { return "cr" }

// IsChunkedUpload implements [Handler].
func (h *ContentRangeHandler) IsChunkedUpload() bool { return h.chunked }

// IsFirstChunk implements [Handler].
func (h *ContentRangeHandler) IsFirstChunk() bool { return h.cr.Start == 0 }

// IsLastChunk implements [Handler].
func (h *ContentRangeHandler) IsLastChunk() bool {
	return h.cr.End >= h.cr.Total-1
}

// IsParallel implements [Handler].
func (h *ContentRangeHandler) IsParallel() bool { return false }

// RequiresFinalChunkOnLastChunk implements [Handler].
func (h *ContentRangeHandler) RequiresFinalChunkOnLastChunk() bool { return true }

// BytesStart returns the starting byte offset of the current chunk.
func (h *ContentRangeHandler) BytesStart() int64 { return h.cr.Start }

// BytesEnd returns the ending byte offset of the current chunk.
func (h *ContentRangeHandler) BytesEnd() int64 { return h.cr.End }

// BytesTotal returns the declared total file size in bytes.
func (h *ContentRangeHandler) BytesTotal() int64 { return h.cr.Total }

// PercentageDone implements [Handler].
// Matches PHP ContentRangeUploadHandler::getPercentageDone: ceil(bytesEnd / bytesTotal * 100).
func (h *ContentRangeHandler) PercentageDone() int {
	if h.cr.Total <= 0 {
		return 0
	}
	return int(math.Ceil(float64(h.cr.End) / float64(h.cr.Total) * 100))
}

// SetPercentageDone implements [Handler].
func (h *ContentRangeHandler) SetPercentageDone(int) {}

// ChunkFileName implements [Handler].
func (h *ContentRangeHandler) ChunkFileName() string {
	total := strconv.FormatInt(h.cr.Total, 10)
	return CreateChunkFileName(h.ID(), h.originalName, h.req, h.cfg, &total, nil)
}

// UploadKey implements [Handler].
func (h *ContentRangeHandler) UploadKey() string {
	total := strconv.FormatInt(h.cr.Total, 10)
	return DeriveStorageKey(string(h.Kind()), h.originalName, h.req, h.cfg, total)
}

// ChunkIndex implements [Handler].
func (h *ContentRangeHandler) ChunkIndex() int { return 0 }

// TotalChunks implements [Handler].
func (h *ContentRangeHandler) TotalChunks() int { return 0 }

// ContentRange implements [Handler].
func (h *ContentRangeHandler) ContentRange() (ContentRange, bool) { return h.cr, h.chunked }

// DeclaredTotalSize implements [Handler].
func (h *ContentRangeHandler) DeclaredTotalSize() (int64, bool) { return h.cr.Total, h.chunked }

// DeclaredChunkSize implements [Handler].
func (h *ContentRangeHandler) DeclaredChunkSize() (int64, bool) {
	if !h.chunked {
		return 0, false
	}
	return h.cr.Length()
}

// Validate implements [Handler].
func (h *ContentRangeHandler) Validate(limits Limits) error {
	if err := validateOriginalName(h.originalName, limits); err != nil {
		return err
	}
	if !h.chunked {
		return newError(ErrInvalidContentRange, "validate", "missing Content-Range header", http.StatusRequestedRangeNotSatisfiable, nil)
	}
	chunkLen, ok := h.cr.Length()
	if !ok {
		return newError(ErrInvalidContentRange, "validate", "invalid Content-Range bounds", http.StatusRequestedRangeNotSatisfiable, nil)
	}
	if h.cr.Total > limits.MaxTotalSize {
		return newError(ErrTotalSizeExceeded, "validate", fmt.Sprintf("declared total size %d exceeds limit %d", h.cr.Total, limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
	}
	if chunkLen > limits.MaxChunkSize {
		return newError(ErrChunkSizeExceeded, "validate", fmt.Sprintf("declared chunk length %d exceeds limit %d", chunkLen, limits.MaxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 2. ChunksInRequestUploadHandler (Plupload)
// ---------------------------------------------------------------------------

// ChunksInRequestHandler handles sequential uploads with 0-indexed `chunk` and `chunks` fields (Plupload).
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\ChunksInRequestUploadHandler.
type ChunksInRequestHandler struct {
	req          *Request
	originalName string
	cfg          Config
	currentChunk int
	totalChunks  int
	parseErr     error
}

// ChunksInRequestRegistration returns the [HandlerRegistration] for [ChunksInRequestHandler].
func ChunksInRequestRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerChunksInRequest,
		CanBeUsed: func(req *Request) (bool, error) {
			return req.Has(ParamChunkNumber) && req.Has(ParamAllChunks), nil
		},
		New: func(req *Request, originalName string, cfg Config) (Handler, error) {
			return NewChunksInRequestHandler(req, originalName, cfg), nil
		},
	}
}

// NewChunksInRequestHandler creates a [ChunksInRequestHandler] from req.
func NewChunksInRequestHandler(req *Request, originalName string, cfg Config) *ChunksInRequestHandler {
	h := &ChunksInRequestHandler{
		req:          req,
		originalName: originalName,
		cfg:          cfg,
	}
	if rawChunk, ok := req.Param(ParamChunkNumber); ok {
		v, err := parseStrictInt(rawChunk)
		if err != nil || v < 0 {
			h.parseErr = newError(ErrInvalidChunkParams, "plupload", "chunk must be a non-negative integer", http.StatusBadRequest, err)
		} else {
			h.currentChunk = v + 1
		}
	}
	if rawTotal, ok := req.Param(ParamAllChunks); ok {
		v, err := parseStrictInt(rawTotal)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "plupload", "chunks must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.totalChunks = v
		}
	}
	return h
}

// Kind implements [Handler].
func (h *ChunksInRequestHandler) Kind() HandlerKind { return HandlerChunksInRequest }

// ID implements [Handler].
func (h *ChunksInRequestHandler) ID() string { return "cnr" }

// IsChunkedUpload implements [Handler].
func (h *ChunksInRequestHandler) IsChunkedUpload() bool { return h.totalChunks > 1 }

// IsFirstChunk implements [Handler].
func (h *ChunksInRequestHandler) IsFirstChunk() bool { return h.currentChunk == 1 }

// IsLastChunk implements [Handler].
func (h *ChunksInRequestHandler) IsLastChunk() bool {
	return h.totalChunks > 0 && h.currentChunk == h.totalChunks
}

// IsParallel implements [Handler].
func (h *ChunksInRequestHandler) IsParallel() bool { return false }

// RequiresFinalChunkOnLastChunk implements [Handler].
func (h *ChunksInRequestHandler) RequiresFinalChunkOnLastChunk() bool { return true }

// PercentageDone implements [Handler].
func (h *ChunksInRequestHandler) PercentageDone() int {
	if h.totalChunks <= 0 {
		return 0
	}
	return int(math.Ceil(float64(h.currentChunk) / float64(h.totalChunks) * 100))
}

// SetPercentageDone implements [Handler].
func (h *ChunksInRequestHandler) SetPercentageDone(int) {}

// ChunkFileName implements [Handler].
func (h *ChunksInRequestHandler) ChunkFileName() string {
	total := strconv.Itoa(h.totalChunks)
	return CreateChunkFileName(h.ID(), h.originalName, h.req, h.cfg, &total, nil)
}

// UploadKey implements [Handler].
func (h *ChunksInRequestHandler) UploadKey() string {
	total := strconv.Itoa(h.totalChunks)
	return DeriveStorageKey(string(h.Kind()), h.originalName, h.req, h.cfg, total)
}

// ChunkIndex implements [Handler].
func (h *ChunksInRequestHandler) ChunkIndex() int { return h.currentChunk }

// TotalChunks implements [Handler].
func (h *ChunksInRequestHandler) TotalChunks() int { return h.totalChunks }

// ContentRange implements [Handler].
func (h *ChunksInRequestHandler) ContentRange() (ContentRange, bool) { return ContentRange{}, false }

// DeclaredTotalSize implements [Handler].
func (h *ChunksInRequestHandler) DeclaredTotalSize() (int64, bool) { return 0, false }

// DeclaredChunkSize implements [Handler].
func (h *ChunksInRequestHandler) DeclaredChunkSize() (int64, bool) { return 0, false }

// Validate implements [Handler].
func (h *ChunksInRequestHandler) Validate(limits Limits) error {
	if err := validateOriginalName(h.originalName, limits); err != nil {
		return err
	}
	if h.parseErr != nil {
		return h.parseErr
	}
	return validateChunkBounds(h.currentChunk, h.totalChunks, limits)
}

// ---------------------------------------------------------------------------
// 3. FlowJSUploadHandler (Flow.js / ng-flow)
// ---------------------------------------------------------------------------

// FlowJSHandler handles parallel uploads from Flow.js (ng-flow).
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\FlowJSUploadHandler.
type FlowJSHandler struct {
	req            *Request
	originalName   string
	cfg            Config
	fileUUID       string
	currentChunk   int
	totalChunks    int
	percentageDone int
	declaredTotal  int64
	hasTotalSize   bool
	declaredChunk  int64
	hasChunkSize   bool
	parseErr       error
}

// FlowJSRegistration returns the [HandlerRegistration] for [FlowJSHandler].
func FlowJSRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerFlowJS,
		CanBeUsed: func(req *Request) (bool, error) {
			return req.Has(ParamFlowChunkNumber) && req.Has(ParamFlowTotalChunks) && req.Has(ParamFlowUUID), nil
		},
		New: func(req *Request, originalName string, cfg Config) (Handler, error) {
			return NewFlowJSHandler(req, originalName, cfg), nil
		},
	}
}

// NewFlowJSHandler creates a [FlowJSHandler] from req.
func NewFlowJSHandler(req *Request, originalName string, cfg Config) *FlowJSHandler {
	h := &FlowJSHandler{
		req:          req,
		originalName: originalName,
		cfg:          cfg,
		fileUUID:     req.Input(ParamFlowUUID, ""),
	}
	if rawChunk, ok := req.Param(ParamFlowChunkNumber); ok {
		v, err := parseStrictInt(rawChunk)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "flow-js", "flowChunkNumber must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.currentChunk = v
		}
	}
	if rawTotal, ok := req.Param(ParamFlowTotalChunks); ok {
		v, err := parseStrictInt(rawTotal)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "flow-js", "flowTotalChunks must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.totalChunks = v
		}
	}
	if v, ok, err := parseOptionalNonNegInt64(req, ParamFlowTotalSize); err != nil {
		h.parseErr = err
	} else if ok {
		h.declaredTotal = v
		h.hasTotalSize = true
	}
	if v, ok, err := parseOptionalNonNegInt64(req, ParamFlowCurrentChunkSize); err != nil {
		h.parseErr = err
	} else if ok {
		h.declaredChunk = v
		h.hasChunkSize = true
	}
	return h
}

// Kind implements [Handler].
func (h *FlowJSHandler) Kind() HandlerKind { return HandlerFlowJS }

// ID implements [Handler].
func (h *FlowJSHandler) ID() string { return "fjs" }

// IsChunkedUpload implements [Handler].
func (h *FlowJSHandler) IsChunkedUpload() bool { return h.totalChunks > 1 }

// IsFirstChunk implements [Handler].
func (h *FlowJSHandler) IsFirstChunk() bool { return h.currentChunk == 1 }

// IsLastChunk implements [Handler].
func (h *FlowJSHandler) IsLastChunk() bool {
	return h.totalChunks > 0 && h.currentChunk == h.totalChunks
}

// IsParallel implements [Handler].
func (h *FlowJSHandler) IsParallel() bool { return true }

// RequiresFinalChunkOnLastChunk implements [Handler].
func (h *FlowJSHandler) RequiresFinalChunkOnLastChunk() bool { return true }

// PercentageDone implements [Handler].
func (h *FlowJSHandler) PercentageDone() int { return h.percentageDone }

// SetPercentageDone implements [Handler].
func (h *FlowJSHandler) SetPercentageDone(pct int) { h.percentageDone = pct }

// ChunkFileName implements [Handler].
func (h *FlowJSHandler) ChunkFileName() string {
	idx := h.currentChunk
	uuid := h.fileUUID
	return CreateChunkFileName(h.ID(), h.originalName, h.req, h.cfg, &uuid, &idx)
}

// UploadKey implements [Handler].
func (h *FlowJSHandler) UploadKey() string {
	return DeriveStorageKey(string(h.Kind()), h.originalName, h.req, h.cfg, h.fileUUID)
}

// ChunkIndex implements [Handler].
func (h *FlowJSHandler) ChunkIndex() int { return h.currentChunk }

// TotalChunks implements [Handler].
func (h *FlowJSHandler) TotalChunks() int { return h.totalChunks }

// ContentRange implements [Handler].
func (h *FlowJSHandler) ContentRange() (ContentRange, bool) { return ContentRange{}, false }

// DeclaredTotalSize implements [Handler].
func (h *FlowJSHandler) DeclaredTotalSize() (int64, bool) { return h.declaredTotal, h.hasTotalSize }

// DeclaredChunkSize implements [Handler].
func (h *FlowJSHandler) DeclaredChunkSize() (int64, bool) { return h.declaredChunk, h.hasChunkSize }

// Validate implements [Handler].
func (h *FlowJSHandler) Validate(limits Limits) error {
	if err := validateOriginalName(h.originalName, limits); err != nil {
		return err
	}
	if err := validateUploadIdentifier(h.fileUUID, limits); err != nil {
		return err
	}
	if h.parseErr != nil {
		return h.parseErr
	}
	if err := validateChunkBounds(h.currentChunk, h.totalChunks, limits); err != nil {
		return err
	}
	return validateDeclaredSizes(h.declaredTotal, h.hasTotalSize, h.declaredChunk, h.hasChunkSize, limits)
}

// ---------------------------------------------------------------------------
// 4. ResumableJSUploadHandler (Resumable.js)
// ---------------------------------------------------------------------------

// ResumableJSHandler handles parallel uploads from Resumable.js.
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\ResumableJSUploadHandler.
type ResumableJSHandler struct {
	req            *Request
	originalName   string
	cfg            Config
	fileUUID       string
	currentChunk   int
	totalChunks    int
	percentageDone int
	declaredTotal  int64
	hasTotalSize   bool
	declaredChunk  int64
	hasChunkSize   bool
	parseErr       error
}

// ResumableJSRegistration returns the [HandlerRegistration] for [ResumableJSHandler].
func ResumableJSRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerResumableJS,
		CanBeUsed: func(req *Request) (bool, error) {
			return req.Has(ParamResumableChunkNumber) && req.Has(ParamResumableTotalChunks) && req.Has(ParamResumableUUID), nil
		},
		New: func(req *Request, originalName string, cfg Config) (Handler, error) {
			return NewResumableJSHandler(req, originalName, cfg), nil
		},
	}
}

// NewResumableJSHandler creates a [ResumableJSHandler] from req.
func NewResumableJSHandler(req *Request, originalName string, cfg Config) *ResumableJSHandler {
	h := &ResumableJSHandler{
		req:          req,
		originalName: originalName,
		cfg:          cfg,
		fileUUID:     req.Input(ParamResumableUUID, ""),
	}
	if rawChunk, ok := req.Param(ParamResumableChunkNumber); ok {
		v, err := parseStrictInt(rawChunk)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "resumable-js", "resumableChunkNumber must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.currentChunk = v
		}
	}
	if rawTotal, ok := req.Param(ParamResumableTotalChunks); ok {
		v, err := parseStrictInt(rawTotal)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "resumable-js", "resumableTotalChunks must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.totalChunks = v
		}
	}
	if v, ok, err := parseOptionalNonNegInt64(req, ParamResumableTotalSize); err != nil {
		h.parseErr = err
	} else if ok {
		h.declaredTotal = v
		h.hasTotalSize = true
	}
	if v, ok, err := parseOptionalNonNegInt64(req, ParamResumableCurrentChunkSize); err != nil {
		h.parseErr = err
	} else if ok {
		h.declaredChunk = v
		h.hasChunkSize = true
	}
	return h
}

// Kind implements [Handler].
func (h *ResumableJSHandler) Kind() HandlerKind { return HandlerResumableJS }

// ID implements [Handler].
func (h *ResumableJSHandler) ID() string { return "rjs" }

// IsChunkedUpload implements [Handler].
func (h *ResumableJSHandler) IsChunkedUpload() bool { return h.totalChunks > 1 }

// IsFirstChunk implements [Handler].
func (h *ResumableJSHandler) IsFirstChunk() bool { return h.currentChunk == 1 }

// IsLastChunk implements [Handler].
func (h *ResumableJSHandler) IsLastChunk() bool {
	return h.totalChunks > 0 && h.currentChunk == h.totalChunks
}

// IsParallel implements [Handler].
func (h *ResumableJSHandler) IsParallel() bool { return true }

// RequiresFinalChunkOnLastChunk implements [Handler].
func (h *ResumableJSHandler) RequiresFinalChunkOnLastChunk() bool { return true }

// PercentageDone implements [Handler].
func (h *ResumableJSHandler) PercentageDone() int { return h.percentageDone }

// SetPercentageDone implements [Handler].
func (h *ResumableJSHandler) SetPercentageDone(pct int) { h.percentageDone = pct }

// ChunkFileName implements [Handler].
func (h *ResumableJSHandler) ChunkFileName() string {
	idx := h.currentChunk
	uuid := h.fileUUID
	return CreateChunkFileName(h.ID(), h.originalName, h.req, h.cfg, &uuid, &idx)
}

// UploadKey implements [Handler].
func (h *ResumableJSHandler) UploadKey() string {
	return DeriveStorageKey(string(h.Kind()), h.originalName, h.req, h.cfg, h.fileUUID)
}

// ChunkIndex implements [Handler].
func (h *ResumableJSHandler) ChunkIndex() int { return h.currentChunk }

// TotalChunks implements [Handler].
func (h *ResumableJSHandler) TotalChunks() int { return h.totalChunks }

// ContentRange implements [Handler].
func (h *ResumableJSHandler) ContentRange() (ContentRange, bool) { return ContentRange{}, false }

// DeclaredTotalSize implements [Handler].
func (h *ResumableJSHandler) DeclaredTotalSize() (int64, bool) {
	return h.declaredTotal, h.hasTotalSize
}

// DeclaredChunkSize implements [Handler].
func (h *ResumableJSHandler) DeclaredChunkSize() (int64, bool) {
	return h.declaredChunk, h.hasChunkSize
}

// Validate implements [Handler].
func (h *ResumableJSHandler) Validate(limits Limits) error {
	if err := validateOriginalName(h.originalName, limits); err != nil {
		return err
	}
	if err := validateUploadIdentifier(h.fileUUID, limits); err != nil {
		return err
	}
	if h.parseErr != nil {
		return h.parseErr
	}
	if err := validateChunkBounds(h.currentChunk, h.totalChunks, limits); err != nil {
		return err
	}
	return validateDeclaredSizes(h.declaredTotal, h.hasTotalSize, h.declaredChunk, h.hasChunkSize, limits)
}

// ---------------------------------------------------------------------------
// 5. DropZoneUploadHandler (Dropzone.js)
// ---------------------------------------------------------------------------

// DropZoneHandler handles parallel uploads from Dropzone.js.
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\DropZoneUploadHandler.
type DropZoneHandler struct {
	req            *Request
	originalName   string
	cfg            Config
	fileUUID       string
	hasUUID        bool
	currentChunk   int
	totalChunks    int
	percentageDone int
	declaredTotal  int64
	hasTotalSize   bool
	declaredChunk  int64
	hasChunkSize   bool
	parseErr       error
}

// DropZoneRegistration returns the [HandlerRegistration] for [DropZoneHandler].
func DropZoneRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerDropZone,
		CanBeUsed: func(req *Request) (bool, error) {
			return req.Has(ParamDropZoneUUID) && req.Has(ParamDropZoneTotalChunks) && req.Has(ParamDropZoneChunkIndex), nil
		},
		New: func(req *Request, originalName string, cfg Config) (Handler, error) {
			return NewDropZoneHandler(req, originalName, cfg), nil
		},
	}
}

// NewDropZoneHandler creates a [DropZoneHandler] from req.
// Matches PHP DropZoneUploadHandler defaults when constructed without request params
// (currentChunk=1, totalChunks=1).
func NewDropZoneHandler(req *Request, originalName string, cfg Config) *DropZoneHandler {
	uuid, hasUUID := req.Param(ParamDropZoneUUID)
	h := &DropZoneHandler{
		req:          req,
		originalName: originalName,
		cfg:          cfg,
		fileUUID:     uuid,
		hasUUID:      hasUUID,
		currentChunk: 1,
		totalChunks:  1,
	}
	if rawIdx, ok := req.Param(ParamDropZoneChunkIndex); ok {
		v, err := parseStrictInt(rawIdx)
		if err != nil || v < 0 {
			h.parseErr = newError(ErrInvalidChunkParams, "dropzone", "dzchunkindex must be a non-negative integer", http.StatusBadRequest, err)
		} else {
			h.currentChunk = v + 1
		}
	}
	if rawTotal, ok := req.Param(ParamDropZoneTotalChunks); ok {
		v, err := parseStrictInt(rawTotal)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "dropzone", "dztotalchunkcount must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.totalChunks = v
		}
	}
	if v, ok, err := parseOptionalNonNegInt64(req, ParamDropZoneFileSize); err != nil {
		h.parseErr = err
	} else if ok {
		h.declaredTotal = v
		h.hasTotalSize = true
	}
	if v, ok, err := parseOptionalNonNegInt64(req, ParamDropZoneChunkSize); err != nil {
		h.parseErr = err
	} else if ok {
		h.declaredChunk = v
		h.hasChunkSize = true
	}
	return h
}

// Kind implements [Handler].
func (h *DropZoneHandler) Kind() HandlerKind { return HandlerDropZone }

// ID implements [Handler].
func (h *DropZoneHandler) ID() string { return "dz" }

// IsChunkedUpload implements [Handler].
func (h *DropZoneHandler) IsChunkedUpload() bool { return h.totalChunks > 1 }

// IsFirstChunk implements [Handler].
func (h *DropZoneHandler) IsFirstChunk() bool { return h.currentChunk == 1 }

// IsLastChunk implements [Handler].
func (h *DropZoneHandler) IsLastChunk() bool {
	return h.totalChunks > 0 && h.currentChunk == h.totalChunks
}

// IsParallel implements [Handler].
func (h *DropZoneHandler) IsParallel() bool { return true }

// RequiresFinalChunkOnLastChunk implements [Handler].
// Dropzone finishes on whichever chunk reaches 100%, so this returns false.
func (h *DropZoneHandler) RequiresFinalChunkOnLastChunk() bool { return false }

// PercentageDone implements [Handler].
func (h *DropZoneHandler) PercentageDone() int { return h.percentageDone }

// SetPercentageDone implements [Handler].
func (h *DropZoneHandler) SetPercentageDone(pct int) { h.percentageDone = pct }

// ChunkFileName implements [Handler].
func (h *DropZoneHandler) ChunkFileName() string {
	idx := h.currentChunk
	var uuidPtr *string
	if h.hasUUID {
		uuid := h.fileUUID
		uuidPtr = &uuid
	}
	return CreateChunkFileName(h.ID(), h.originalName, h.req, h.cfg, uuidPtr, &idx)
}

// UploadKey implements [Handler].
func (h *DropZoneHandler) UploadKey() string {
	return DeriveStorageKey(string(h.Kind()), h.originalName, h.req, h.cfg, h.fileUUID)
}

// ChunkIndex implements [Handler].
func (h *DropZoneHandler) ChunkIndex() int { return h.currentChunk }

// TotalChunks implements [Handler].
func (h *DropZoneHandler) TotalChunks() int { return h.totalChunks }

// ContentRange implements [Handler].
func (h *DropZoneHandler) ContentRange() (ContentRange, bool) { return ContentRange{}, false }

// DeclaredTotalSize implements [Handler].
func (h *DropZoneHandler) DeclaredTotalSize() (int64, bool) { return h.declaredTotal, h.hasTotalSize }

// DeclaredChunkSize implements [Handler].
func (h *DropZoneHandler) DeclaredChunkSize() (int64, bool) { return h.declaredChunk, h.hasChunkSize }

// Validate implements [Handler].
func (h *DropZoneHandler) Validate(limits Limits) error {
	if err := validateOriginalName(h.originalName, limits); err != nil {
		return err
	}
	if err := validateUploadIdentifier(h.fileUUID, limits); err != nil {
		return err
	}
	if h.parseErr != nil {
		return h.parseErr
	}
	if err := validateChunkBounds(h.currentChunk, h.totalChunks, limits); err != nil {
		return err
	}
	return validateDeclaredSizes(h.declaredTotal, h.hasTotalSize, h.declaredChunk, h.hasChunkSize, limits)
}

// ---------------------------------------------------------------------------
// 6. ChunksInRequestSimpleUploadHandler (simple-uploader)
// ---------------------------------------------------------------------------

// ChunksInRequestSimpleHandler handles sequential 1-indexed `chunkNumber`/`totalChunks` uploads.
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\ChunksInRequestSimpleUploadHandler.
type ChunksInRequestSimpleHandler struct {
	ChunksInRequestHandler
}

// ChunksInRequestSimpleRegistration returns the [HandlerRegistration] for [ChunksInRequestSimpleHandler].
func ChunksInRequestSimpleRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerChunksInRequestSimple,
		CanBeUsed: func(req *Request) (bool, error) {
			return req.Has(ParamSimpleChunkNumber) && req.Has(ParamSimpleTotalChunks), nil
		},
		New: func(req *Request, originalName string, cfg Config) (Handler, error) {
			return NewChunksInRequestSimpleHandler(req, originalName, cfg), nil
		},
	}
}

// NewChunksInRequestSimpleHandler creates a [ChunksInRequestSimpleHandler] from req.
func NewChunksInRequestSimpleHandler(req *Request, originalName string, cfg Config) *ChunksInRequestSimpleHandler {
	h := &ChunksInRequestSimpleHandler{
		ChunksInRequestHandler: ChunksInRequestHandler{
			req:          req,
			originalName: originalName,
			cfg:          cfg,
		},
	}
	if rawChunk, ok := req.Param(ParamSimpleChunkNumber); ok {
		v, err := parseStrictInt(rawChunk)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "simple-uploader", "chunkNumber must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.currentChunk = v
		}
	}
	if rawTotal, ok := req.Param(ParamSimpleTotalChunks); ok {
		v, err := parseStrictInt(rawTotal)
		if err != nil || v < 1 {
			h.parseErr = newError(ErrInvalidChunkParams, "simple-uploader", "totalChunks must be a positive integer", http.StatusBadRequest, err)
		} else {
			h.totalChunks = v
		}
	}
	return h
}

// Kind implements [Handler].
func (h *ChunksInRequestSimpleHandler) Kind() HandlerKind { return HandlerChunksInRequestSimple }

// UploadKey implements [Handler].
func (h *ChunksInRequestSimpleHandler) UploadKey() string {
	total := strconv.Itoa(h.totalChunks)
	return DeriveStorageKey(string(h.Kind()), h.originalName, h.req, h.cfg, total)
}

// ---------------------------------------------------------------------------
// 7. NgFileUploadHandler (ng-file-upload)
// ---------------------------------------------------------------------------

// NgFileUploadHandler handles sequential uploads from ng-file-upload.
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\NgFileUploadHandler.
type NgFileUploadHandler struct {
	ChunksInRequestHandler
	totalSize        int64
	chunkSize        int64
	currentChunkSize int64
	hasSizes         bool
}

// NgFileUploadRegistration returns the [HandlerRegistration] for [NgFileUploadHandler].
func NgFileUploadRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerNgFileUpload,
		CanBeUsed: func(req *Request) (bool, error) {
			return canUseNgFileUpload(req)
		},
		New: func(req *Request, originalName string, cfg Config) (Handler, error) {
			return NewNgFileUploadHandler(req, originalName, cfg), nil
		},
	}
}

func canUseNgFileUpload(req *Request) (bool, error) {
	if !req.Has(ParamNgChunkNumber) ||
		!req.Has(ParamNgTotalSize) ||
		!req.Has(ParamNgChunkSize) ||
		!req.Has(ParamNgCurrentChunkSize) {
		return false, nil
	}

	rawNum := req.Input(ParamNgChunkNumber, "")
	rawTotal := req.Input(ParamNgTotalSize, "")
	rawChunkSize := req.Input(ParamNgChunkSize, "")
	rawCurrentSize := req.Input(ParamNgCurrentChunkSize, "")

	isDigits := isAllASCIIDigits(rawNum) &&
		isAllASCIIDigits(rawTotal) &&
		isAllASCIIDigits(rawChunkSize) &&
		isAllASCIIDigits(rawCurrentSize)

	// Match PHP NgFileUploadHandler::checkChunkParams:
	// numeric comparisons throw ChunkInvalidValueException before returning $isInteger.
	if num, err := parseStrictInt64(rawNum); err == nil && num < 0 {
		return false, newError(ErrInvalidChunkParams, "ng-file-upload", "_chunkNumber must not be negative", http.StatusBadRequest, nil)
	}
	if tot, err := parseStrictInt64(rawTotal); err == nil && tot < 0 {
		return false, newError(ErrInvalidChunkParams, "ng-file-upload", "_totalSize must not be negative", http.StatusBadRequest, nil)
	}
	cs, csErr := parseStrictInt64(rawChunkSize)
	ccs, ccsErr := parseStrictInt64(rawCurrentSize)
	if csErr == nil && ccsErr == nil && cs < ccs {
		return false, newError(ErrInvalidChunkParams, "ng-file-upload", "_chunkSize must be greater than or equal to _currentChunkSize", http.StatusBadRequest, nil)
	}

	return isDigits, nil
}

// NewNgFileUploadHandler creates an [NgFileUploadHandler] from req.
func NewNgFileUploadHandler(req *Request, originalName string, cfg Config) *NgFileUploadHandler {
	h := &NgFileUploadHandler{
		ChunksInRequestHandler: ChunksInRequestHandler{
			req:          req,
			originalName: originalName,
			cfg:          cfg,
			currentChunk: 1,
		},
	}
	if rawNum, ok := req.Param(ParamNgChunkNumber); ok {
		v, err := parseStrictInt(rawNum)
		if err != nil || v < 0 {
			h.parseErr = newError(ErrInvalidChunkParams, "ng-file-upload", "_chunkNumber must be a non-negative integer", http.StatusBadRequest, err)
		} else {
			h.currentChunk = v + 1
		}
	}
	rawTotal, hasTotal := req.Param(ParamNgTotalSize)
	rawChunkSize, hasChunkSize := req.Param(ParamNgChunkSize)
	rawCurrentSize, hasCurrentSize := req.Param(ParamNgCurrentChunkSize)
	if hasTotal && hasChunkSize && hasCurrentSize {
		tot, err1 := parseStrictInt64(rawTotal)
		cs, err2 := parseStrictInt64(rawChunkSize)
		ccs, err3 := parseStrictInt64(rawCurrentSize)
		if err1 != nil || err2 != nil || err3 != nil || tot < 0 || cs < 0 || ccs < 0 || cs < ccs {
			h.parseErr = newError(ErrInvalidChunkParams, "ng-file-upload", "invalid ng-file-upload size parameters", http.StatusBadRequest, nil)
		} else {
			h.totalSize = tot
			h.chunkSize = cs
			h.currentChunkSize = ccs
			h.hasSizes = true
			if cs > 0 {
				// Integer ceil(tot / cs) without floating-point precision loss.
				q := tot / cs
				if tot%cs != 0 {
					q++
				}
				if q > math.MaxInt {
					h.parseErr = newError(ErrChunkCountExceeded, "ng-file-upload", "computed chunk count overflows int", http.StatusRequestEntityTooLarge, nil)
				} else {
					h.totalChunks = int(q)
				}
			}
		}
	}
	return h
}

// Kind implements [Handler].
func (h *NgFileUploadHandler) Kind() HandlerKind { return HandlerNgFileUpload }

// UploadKey implements [Handler].
func (h *NgFileUploadHandler) UploadKey() string {
	total := strconv.Itoa(h.totalChunks)
	return DeriveStorageKey(string(h.Kind()), h.originalName, h.req, h.cfg, total)
}

// DeclaredTotalSize implements [Handler].
func (h *NgFileUploadHandler) DeclaredTotalSize() (int64, bool) { return h.totalSize, h.hasSizes }

// DeclaredChunkSize implements [Handler].
func (h *NgFileUploadHandler) DeclaredChunkSize() (int64, bool) {
	return h.currentChunkSize, h.hasSizes
}

// Validate implements [Handler].
func (h *NgFileUploadHandler) Validate(limits Limits) error {
	if err := h.ChunksInRequestHandler.Validate(limits); err != nil {
		return err
	}
	if !h.hasSizes || h.chunkSize <= 0 {
		return newError(ErrInvalidChunkParams, "ng-file-upload", "_chunkSize must be positive", http.StatusBadRequest, nil)
	}
	if h.chunkSize > limits.MaxChunkSize {
		return newError(ErrChunkSizeExceeded, "ng-file-upload", fmt.Sprintf("_chunkSize %d exceeds limit %d", h.chunkSize, limits.MaxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}
	return validateDeclaredSizes(h.totalSize, true, h.currentChunkSize, true, limits)
}

// ---------------------------------------------------------------------------
// 8. SingleUploadHandler (fallback)
// ---------------------------------------------------------------------------

// SingleHandler handles non-chunked single-file uploads.
// PHP equivalent: Pion\Laravel\ChunkUpload\Handler\SingleUploadHandler.
type SingleHandler struct {
	originalName string
}

// SingleRegistration returns the [HandlerRegistration] for [SingleHandler].
func SingleRegistration() HandlerRegistration {
	return HandlerRegistration{
		Kind: HandlerSingle,
		CanBeUsed: func(*Request) (bool, error) {
			return false, nil
		},
		New: func(_ *Request, originalName string, _ Config) (Handler, error) {
			return &SingleHandler{originalName: originalName}, nil
		},
	}
}

// Kind implements [Handler].
func (h *SingleHandler) Kind() HandlerKind { return HandlerSingle }

// ID implements [Handler].
func (h *SingleHandler) ID() string { return "single" }

// IsChunkedUpload implements [Handler].
func (h *SingleHandler) IsChunkedUpload() bool { return false }

// IsFirstChunk implements [Handler].
func (h *SingleHandler) IsFirstChunk() bool { return true }

// IsLastChunk implements [Handler].
func (h *SingleHandler) IsLastChunk() bool { return true }

// IsParallel implements [Handler].
func (h *SingleHandler) IsParallel() bool { return false }

// RequiresFinalChunkOnLastChunk implements [Handler].
func (h *SingleHandler) RequiresFinalChunkOnLastChunk() bool { return true }

// PercentageDone implements [Handler].
func (h *SingleHandler) PercentageDone() int { return 100 }

// SetPercentageDone implements [Handler].
func (h *SingleHandler) SetPercentageDone(int) {}

// ChunkFileName implements [Handler].
func (h *SingleHandler) ChunkFileName() string { return "" }

// UploadKey implements [Handler].
func (h *SingleHandler) UploadKey() string { return "" }

// ChunkIndex implements [Handler].
func (h *SingleHandler) ChunkIndex() int { return 0 }

// TotalChunks implements [Handler].
func (h *SingleHandler) TotalChunks() int { return 0 }

// ContentRange implements [Handler].
func (h *SingleHandler) ContentRange() (ContentRange, bool) { return ContentRange{}, false }

// DeclaredTotalSize implements [Handler].
func (h *SingleHandler) DeclaredTotalSize() (int64, bool) { return 0, false }

// DeclaredChunkSize implements [Handler].
func (h *SingleHandler) DeclaredChunkSize() (int64, bool) { return 0, false }

// Validate implements [Handler].
func (h *SingleHandler) Validate(limits Limits) error {
	return validateOriginalName(h.originalName, limits)
}

// ---------------------------------------------------------------------------
// Shared validation helpers
// ---------------------------------------------------------------------------

func validateOriginalName(name string, limits Limits) error {
	if strings.ContainsRune(name, 0) {
		return newError(ErrInvalidChunkParams, "validate", "filename must not contain NUL bytes", http.StatusBadRequest, nil)
	}
	if len(name) > limits.MaxFilenameLength {
		return newError(ErrInvalidChunkParams, "validate", fmt.Sprintf("filename length exceeds maximum of %d bytes", limits.MaxFilenameLength), http.StatusBadRequest, nil)
	}
	return nil
}

func validateUploadIdentifier(id string, limits Limits) error {
	if strings.TrimSpace(id) == "" {
		return newError(ErrInvalidUploadID, "validate", "upload identifier must not be empty", http.StatusBadRequest, nil)
	}
	if strings.ContainsRune(id, 0) {
		return newError(ErrInvalidUploadID, "validate", "upload identifier must not contain NUL bytes", http.StatusBadRequest, nil)
	}
	if len(id) > limits.MaxIdentifierLength {
		return newError(ErrInvalidUploadID, "validate", fmt.Sprintf("upload identifier length exceeds maximum of %d bytes", limits.MaxIdentifierLength), http.StatusBadRequest, nil)
	}
	return nil
}

func validateChunkBounds(current, total int, limits Limits) error {
	if total < 1 {
		return newError(ErrInvalidChunkParams, "validate", "total chunks must be at least 1", http.StatusBadRequest, nil)
	}
	if total > limits.MaxChunks {
		return newError(ErrChunkCountExceeded, "validate", fmt.Sprintf("total chunks %d exceeds maximum %d", total, limits.MaxChunks), http.StatusRequestEntityTooLarge, nil)
	}
	if current < 1 || current > total {
		return newError(ErrInvalidChunkParams, "validate", fmt.Sprintf("chunk index %d out of bounds 1..%d", current, total), http.StatusBadRequest, nil)
	}
	return nil
}

func validateDeclaredSizes(total int64, hasTotal bool, chunk int64, hasChunk bool, limits Limits) error {
	if hasTotal && total > limits.MaxTotalSize {
		return newError(ErrTotalSizeExceeded, "validate", fmt.Sprintf("declared total size %d exceeds maximum %d", total, limits.MaxTotalSize), http.StatusRequestEntityTooLarge, nil)
	}
	if hasChunk && chunk > limits.MaxChunkSize {
		return newError(ErrChunkSizeExceeded, "validate", fmt.Sprintf("declared chunk size %d exceeds maximum %d", chunk, limits.MaxChunkSize), http.StatusRequestEntityTooLarge, nil)
	}
	return nil
}

func parseStrictInt(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, fmt.Errorf("empty integer")
	}
	v, err := strconv.Atoi(trimmed)
	if err != nil {
		return 0, err
	}
	return v, nil
}

func parseStrictInt64(raw string) (int64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, fmt.Errorf("empty integer")
	}
	return strconv.ParseInt(trimmed, 10, 64)
}

func parseOptionalNonNegInt64(req *Request, key string) (int64, bool, error) {
	raw, ok := req.Param(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return 0, false, nil
	}
	v, err := parseStrictInt64(raw)
	if err != nil || v < 0 {
		return 0, false, newError(ErrInvalidChunkParams, "validate", fmt.Sprintf("%s must be a non-negative integer", key), http.StatusBadRequest, err)
	}
	return v, true, nil
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
