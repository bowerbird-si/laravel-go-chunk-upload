package chunkupload

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// ContentRange represents a validated RFC 7233 byte range (`bytes start-end/total`).
type ContentRange struct {
	// Start is the zero-based inclusive starting byte offset.
	Start int64
	// End is the zero-based inclusive ending byte offset.
	End int64
	// Total is the declared total byte length of the complete file.
	Total int64
}

// Length returns the exact byte length of this chunk (`End - Start + 1`),
// returning false if the subtraction or addition would overflow int64.
func (r ContentRange) Length() (int64, bool) {
	if r.Start < 0 || r.End < r.Start || r.Total <= 0 || r.End >= r.Total {
		return 0, false
	}
	diff := r.End - r.Start
	if diff == 1<<63-1 {
		return 0, false
	}
	return diff + 1, true
}

// IsFirst reports whether this range starts at byte offset 0.
func (r ContentRange) IsFirst() bool {
	return r.Start == 0
}

// IsLast reports whether this range ends at the final byte (`Total - 1`).
func (r ContentRange) IsLast() bool {
	return r.Total > 0 && r.End == r.Total-1
}

var contentRangePattern = regexp.MustCompile(`^bytes ([0-9]+)-([0-9]+)/([0-9]+)$`)

// ParseContentRange strictly parses an RFC 7233 Content-Range header of the form
// `bytes <start>-<end>/<total>`.
//
// It returns [ErrContentRangeTooLarge] when any integer overflows int64, and
// [ErrInvalidContentRange] when the syntax is invalid, total <= 0, start > end,
// or end >= total.
func ParseContentRange(header string) (ContentRange, error) {
	trimmed := strings.TrimSpace(header)
	matches := contentRangePattern.FindStringSubmatch(trimmed)
	if matches == nil {
		return ContentRange{}, newError(ErrInvalidContentRange, "content-range", "malformed Content-Range header", http.StatusRequestedRangeNotSatisfiable, nil)
	}

	start, err := parseRangeInt64(matches[1])
	if err != nil {
		return ContentRange{}, err
	}
	end, err := parseRangeInt64(matches[2])
	if err != nil {
		return ContentRange{}, err
	}
	total, err := parseRangeInt64(matches[3])
	if err != nil {
		return ContentRange{}, err
	}

	if total <= 0 {
		return ContentRange{}, newError(ErrInvalidContentRange, "content-range", "Content-Range total must be positive", http.StatusRequestedRangeNotSatisfiable, nil)
	}
	if start > end {
		return ContentRange{}, newError(ErrInvalidContentRange, "content-range", "Content-Range start exceeds end", http.StatusRequestedRangeNotSatisfiable, nil)
	}
	if end >= total {
		return ContentRange{}, newError(ErrInvalidContentRange, "content-range", "Content-Range end exceeds total length", http.StatusRequestedRangeNotSatisfiable, nil)
	}
	cr := ContentRange{Start: start, End: end, Total: total}
	if _, ok := cr.Length(); !ok {
		return ContentRange{}, newError(ErrContentRangeTooLarge, "content-range", "Content-Range chunk length overflows int64", http.StatusRequestedRangeNotSatisfiable, nil)
	}
	return cr, nil
}

// matchContentRange matches a header for HandlerFactory detection.
// If the header does not match the `bytes <digits>-<digits>/<digits>` pattern
// (for example empty or "bytes ss-ss"), it reports matched=false, err=nil so
// HandlerFactory.DetectKind matches PHP's fallback fixture. FileReceiver.Receive
// separately rejects any non-empty malformed Content-Range header so it cannot
// silently finish as a single upload.
func matchContentRange(header string) (ContentRange, bool, error) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return ContentRange{}, false, nil
	}
	if !contentRangePattern.MatchString(trimmed) {
		return ContentRange{}, false, nil
	}
	cr, err := ParseContentRange(trimmed)
	if err != nil {
		return ContentRange{}, true, err
	}
	return cr, true, nil
}

func parseRangeInt64(raw string) (int64, error) {
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, newError(ErrContentRangeTooLarge, "content-range", "Content-Range value is too large", http.StatusRequestedRangeNotSatisfiable, err)
		}
		return 0, newError(ErrInvalidContentRange, "content-range", "invalid Content-Range integer", http.StatusRequestedRangeNotSatisfiable, err)
	}
	return v, nil
}

// UploadedChunk represents a single uploaded file or chunk payload extracted
// from an HTTP request.
type UploadedChunk struct {
	// OriginalName is the untrusted filename provided by the client.
	// Never use it directly as a filesystem path.
	OriginalName string

	// ContentType is the client-provided MIME type (untrusted).
	ContentType string

	// Size is the known byte size of the chunk, or -1 if unknown.
	Size int64

	// Open returns a fresh stream for reading the chunk bytes.
	Open func() (io.ReadCloser, error)

	// Err records a pre-existing upload error (PHP UploadedFile::isValid() == false).
	Err error
}

// NewBytesChunk constructs an [UploadedChunk] backed by an in-memory byte slice.
func NewBytesChunk(originalName, contentType string, data []byte) *UploadedChunk {
	copied := bytes.Clone(data)
	return &UploadedChunk{
		OriginalName: originalName,
		ContentType:  contentType,
		Size:         int64(len(copied)),
		Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(copied)), nil
		},
	}
}

// NewFileChunk constructs an [UploadedChunk] backed by an existing file on disk.
func NewFileChunk(originalName, contentType, path string, size int64) *UploadedChunk {
	return &UploadedChunk{
		OriginalName: originalName,
		ContentType:  contentType,
		Size:         size,
		Open: func() (io.ReadCloser, error) {
			return os.Open(path)
		},
	}
}

// IsValid reports whether the uploaded chunk has no pre-existing upload error
// and can be opened.
func (u *UploadedChunk) IsValid() bool {
	return u != nil && u.Err == nil && u.Open != nil
}

// Request is a framework-free view of an incoming upload request.
type Request struct {
	// Headers holds HTTP request headers (matched case-insensitively).
	Headers map[string]string

	// Params holds merged query and form parameters (matched case-sensitively,
	// matching Laravel's Request::input and Request::has).
	Params map[string]string

	// ClientIP is the client IP address used when UseBrowserInfoForName is active.
	ClientIP string

	// UserAgent is the client User-Agent header; if empty, falls back to "no-browser"
	// when UseBrowserInfoForName is active (matching PHP).
	UserAgent string

	// SessionID is the active session identifier, or "" when no session is active.
	SessionID string

	// OwnerID optionally binds uploads to an authenticated application principal
	// (for example a user ID). When set, it is mixed into DeriveStorageKey so
	// different authenticated users never collide even on sessionless routes.
	OwnerID string

	// File is the uploaded chunk file, or nil if no file was sent.
	File *UploadedChunk
}

// Header returns the value of the named HTTP header (case-insensitive) or "".
func (r *Request) Header(name string) string {
	if r == nil || len(r.Headers) == 0 {
		return ""
	}
	if v, ok := r.Headers[name]; ok {
		return v
	}
	for k, v := range r.Headers {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return ""
}

// HasHeader reports whether the named HTTP header key is present (case-insensitive).
func (r *Request) HasHeader(name string) bool {
	if r == nil || len(r.Headers) == 0 {
		return false
	}
	if _, ok := r.Headers[name]; ok {
		return true
	}
	for k := range r.Headers {
		if strings.EqualFold(k, name) {
			return true
		}
	}
	return false
}

// Has reports whether parameter key is present in r.Params.
// PHP equivalent: $request->has($key).
func (r *Request) Has(key string) bool {
	if r == nil || len(r.Params) == 0 {
		return false
	}
	_, ok := r.Params[key]
	return ok
}

// Param returns the value of parameter key and whether it was present.
func (r *Request) Param(key string) (string, bool) {
	if r == nil || len(r.Params) == 0 {
		return "", false
	}
	v, ok := r.Params[key]
	return v, ok
}

// Input returns the value of parameter key, or defaultVal if absent.
func (r *Request) Input(key, defaultVal string) string {
	if v, ok := r.Param(key); ok {
		return v
	}
	return defaultVal
}

// effectiveUserAgent returns UserAgent (falling back to Header("User-Agent")
// and then PHP's "no-browser" default).
func (r *Request) effectiveUserAgent() string {
	if r == nil {
		return "no-browser"
	}
	if r.UserAgent != "" {
		return r.UserAgent
	}
	if ua := r.Header("User-Agent"); ua != "" {
		return ua
	}
	return "no-browser"
}

const (
	httpMultipartOverheadBytes int64 = 1 << 20 // 1 MiB for headers, boundaries, and text fields
	httpMaxMultipartParts            = 128
	httpMaxTextFieldBytes      int64 = 64 << 10
)

// RequestFromHTTP extracts a framework-free [Request] from a standard [*http.Request].
//
// Pass fileField as the multipart file field name (for example "file"), or "" to
// take the first uploaded file in the request. The returned cleanup function
// removes any temporary file created while reading the multipart body and must
// be called when the request finishes.
//
// RequestFromHTTP caps the whole HTTP request body (MaxChunkSize + 1 MiB),
// counts all multipart parts (text and file) against a 128-part ceiling,
// rejects duplicate Content-Range headers, and enforces limits.MaxChunkSize
// without draining oversized streams.
func RequestFromHTTP(r *http.Request, fileField string, limits Limits) (*Request, func(), error) {
	noop := func() {}
	if r == nil {
		return nil, noop, newError(ErrInvalidChunkParams, "http", "http request is nil", http.StatusBadRequest, nil)
	}
	if err := limits.Validate(); err != nil {
		return nil, noop, err
	}

	// Reject duplicate Content-Range headers before flattening headers.
	if len(r.Header.Values("Content-Range")) > 1 {
		return nil, noop, newError(ErrInvalidContentRange, "http", "multiple Content-Range headers are not allowed", http.StatusRequestedRangeNotSatisfiable, nil)
	}

	req := &Request{
		Headers:   make(map[string]string, len(r.Header)),
		Params:    make(map[string]string),
		ClientIP:  clientIPFromHTTP(r),
		UserAgent: r.UserAgent(),
	}
	for k, vals := range r.Header {
		if len(vals) > 0 {
			req.Headers[strings.ToLower(k)] = vals[0]
		}
	}
	if r.URL != nil {
		for k, vals := range r.URL.Query() {
			if len(vals) > 0 {
				req.Params[k] = vals[len(vals)-1]
			}
		}
	}

	if r.Body == nil {
		return req, noop, nil
	}

	mediaType, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mediaType != "multipart/form-data" {
		if mediaType == "application/x-www-form-urlencoded" {
			r.Body = http.MaxBytesReader(nil, r.Body, httpMultipartOverheadBytes)
			if err := r.ParseForm(); err != nil {
				return nil, noop, newError(ErrInvalidChunkParams, "http", "failed to parse form body", http.StatusBadRequest, err)
			}
			for k, vals := range r.PostForm {
				if len(vals) > 0 {
					req.Params[k] = vals[len(vals)-1]
				}
			}
		}
		return req, noop, nil
	}

	boundary := params["boundary"]
	if boundary == "" {
		return nil, noop, newError(ErrInvalidChunkParams, "http", "missing multipart boundary", http.StatusBadRequest, nil)
	}

	// Enforce a strict whole-request byte budget before constructing the multipart reader.
	maxBodyBytes := limits.MaxChunkSize + httpMultipartOverheadBytes
	limitedBody := http.MaxBytesReader(nil, r.Body, maxBodyBytes)
	mr := multipart.NewReader(limitedBody, boundary)

	var tempPath string
	cleanup := func() {
		if tempPath != "" {
			_ = os.Remove(tempPath)
		}
	}

	partCount := 0
	var totalTextBytes int64
	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			cleanup()
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				return nil, noop, newError(ErrChunkSizeExceeded, "http", "request body exceeds maximum allowed size", http.StatusRequestEntityTooLarge, err)
			}
			return nil, noop, newError(ErrUploadFailed, "http", "failed to read multipart upload", http.StatusBadRequest, err)
		}

		partCount++
		if partCount > httpMaxMultipartParts {
			cleanup()
			return nil, noop, newError(ErrInvalidChunkParams, "http", "too many multipart parts", http.StatusBadRequest, nil)
		}

		name := part.FormName()
		filename := part.FileName()
		if filename == "" {
			var buf bytes.Buffer
			n, exceeded, readErr := copyBounded(&buf, part, httpMaxTextFieldBytes)
			if readErr != nil {
				cleanup()
				var maxBytesErr *http.MaxBytesError
				if errors.As(readErr, &maxBytesErr) {
					return nil, noop, newError(ErrChunkSizeExceeded, "http", "request body exceeds maximum allowed size", http.StatusRequestEntityTooLarge, readErr)
				}
				return nil, noop, newError(ErrUploadFailed, "http", "failed to read form field", http.StatusBadRequest, readErr)
			}
			if exceeded {
				cleanup()
				return nil, noop, newError(ErrInvalidChunkParams, "http", "form field exceeds size limit", http.StatusRequestEntityTooLarge, nil)
			}
			totalTextBytes += n
			if totalTextBytes > httpMultipartOverheadBytes {
				cleanup()
				return nil, noop, newError(ErrInvalidChunkParams, "http", "total form text exceeds size limit", http.StatusRequestEntityTooLarge, nil)
			}
			if name != "" {
				req.Params[name] = buf.String()
			}
			continue
		}

		// File part: reject extra unexpected file parts rather than draining unbounded bodies.
		if req.File != nil || (fileField != "" && name != fileField) {
			cleanup()
			return nil, noop, newError(ErrInvalidChunkParams, "http", "unexpected file part in chunk upload request", http.StatusBadRequest, nil)
		}

		tmp, err := os.CreateTemp("", "chunkupload-http-*")
		if err != nil {
			cleanup()
			return nil, noop, newError(ErrChunkSave, "http", "failed to allocate temporary upload file", http.StatusInternalServerError, err)
		}
		tempPath = tmp.Name()

		written, exceeded, copyErr := copyBounded(tmp, part, limits.MaxChunkSize)
		closeErr := tmp.Close()
		if copyErr != nil {
			cleanup()
			var maxBytesErr *http.MaxBytesError
			if errors.As(copyErr, &maxBytesErr) {
				return nil, noop, newError(ErrChunkSizeExceeded, "http", "request body exceeds maximum allowed size", http.StatusRequestEntityTooLarge, copyErr)
			}
			return nil, noop, newError(ErrUploadFailed, "http", "failed to read uploaded chunk", http.StatusBadRequest, copyErr)
		}
		if closeErr != nil {
			cleanup()
			return nil, noop, newError(ErrChunkSave, "http", "failed to close temporary upload file", http.StatusInternalServerError, closeErr)
		}
		if exceeded {
			// Return promptly without calling part.Close() so Go does not drain the rest of the body.
			cleanup()
			return nil, noop, newError(ErrChunkSizeExceeded, "http", fmt.Sprintf("uploaded chunk exceeds maximum size of %d bytes", limits.MaxChunkSize), http.StatusRequestEntityTooLarge, nil)
		}

		req.File = NewFileChunk(
			baseFilename(filename),
			part.Header.Get("Content-Type"),
			tempPath,
			written,
		)
	}

	return req, cleanup, nil
}

// copyBounded copies at most limit bytes from src to dst without ever adding 1
// to math.MaxInt64. It returns (written, exceeded, err). If limit < 0, copying
// is unbounded.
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
	// Check whether src has at least one more byte past limit without integer overflow.
	// Require EOF to confirm an exact fit; loop past transient (0, nil) reads.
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

func clientIPFromHTTP(r *http.Request) string {
	if r == nil || r.RemoteAddr == "" {
		return ""
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func baseFilename(raw string) string {
	replaced := strings.ReplaceAll(raw, `\`, "/")
	return path.Base(replaced)
}
