package laravelchunkupload

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"

	"go.laravel.com/web"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

const multipartOverheadBytes int64 = 1 << 20 // 1 MiB for multipart headers and form fields

// ApplyRequestLimits tightens r's Laravel body/upload limits before multipart
// parsing so oversized chunk requests are rejected by the framework before
// staging large files on disk.
//
// In Laravel for Go's [web.Limits], negative values (such as [web.NoLimit])
// mean unlimited while zero is an explicit enforceable limit. ApplyRequestLimits
// preserves zero and any already-tighter route limits, tightening only unlimited
// (< 0) or looser caps to MaxChunkSize + 1 MiB (Uploads), 1 (Files), 128 (Fields),
// and 1 MiB (Body).
func ApplyRequestLimits(r *web.Request, cfg Config) {
	if r == nil {
		return
	}
	lim := r.Limits()
	maxUploads := cfg.Limits.MaxChunkSize + multipartOverheadBytes
	if maxUploads <= 0 || cfg.Limits.MaxChunkSize > chunkupload.HardMaxByteLimit-multipartOverheadBytes {
		maxUploads = chunkupload.HardMaxByteLimit
	}
	if lim.Uploads < 0 || lim.Uploads > maxUploads {
		lim.Uploads = maxUploads
	}
	if lim.Files < 0 || lim.Files > 1 {
		lim.Files = 1
	}
	if lim.Fields < 0 || lim.Fields > 128 {
		lim.Fields = 128
	}
	if lim.Body < 0 || lim.Body > multipartOverheadBytes {
		lim.Body = multipartOverheadBytes
	}
	r.SetLimits(lim)
}

// LimitMiddleware returns a Laravel route middleware that calls
// [ApplyRequestLimits] using the application's configured [Package] limits
// before the route handler or body parser runs.
func LimitMiddleware() web.Middleware {
	return web.MiddlewareFunc(func(r *web.Request, next web.Next) *web.Response {
		ApplyRequestLimits(r, ConfigFrom(r))
		return next(r)
	})
}

// ExtractRequest builds a framework-free [*chunkupload.Request] from a
// Laravel for Go [*web.Request], combining headers, query parameters, parsed
// multipart/form fields, client IP, User-Agent, optional session ID, and the
// uploaded file at fileField (or the first uploaded file when fileField == "").
//
// Duplicate Content-Range headers are rejected with
// [chunkupload.ErrInvalidContentRange].
func ExtractRequest(r *web.Request, fileField string) (*chunkupload.Request, error) {
	if r == nil {
		return nil, chunkupload.ErrMissingFile
	}

	if vals := r.Header.Values(chunkupload.HeaderContentRange); len(vals) > 1 {
		return nil, fmt.Errorf("%w: duplicate Content-Range headers", chunkupload.ErrInvalidContentRange)
	}

	req := &chunkupload.Request{
		Headers:   make(map[string]string, len(r.Header)),
		Params:    make(map[string]string),
		ClientIP:  r.IP(),
		UserAgent: r.Header.Get("User-Agent"),
	}
	for k, vals := range r.Header {
		if len(vals) > 0 {
			req.Headers[strings.ToLower(k)] = vals[0]
		}
	}
	if r.HasSession() {
		req.SessionID = r.Session().ID()
	}

	// Query parameters first, then body parameters override (matching Laravel's Request::input).
	if r.URL != nil {
		for k, vals := range r.URL.Query() {
			if len(vals) > 0 {
				req.Params[k] = vals[len(vals)-1]
			}
		}
	}

	bound, err := r.Bind[map[string]any]()
	if err != nil {
		if isPayloadTooLarge(err) {
			return nil, fmt.Errorf("%w: request body exceeds maximum upload limit", chunkupload.ErrChunkSizeExceeded)
		}
		return nil, err
	}

	var upload *web.Upload
	keys := make([]string, 0, len(bound))
	for k := range bound {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		v := bound[k]
		switch val := v.(type) {
		case *web.Upload:
			if fileField != "" {
				if k == fileField && upload == nil {
					upload = val
				}
			} else if upload == nil {
				upload = val
			}
		case []any:
			if upload == nil && (fileField == "" || k == fileField) {
				for _, elem := range val {
					if u, ok := elem.(*web.Upload); ok {
						upload = u
						break
					}
				}
			}
		case string:
			req.Params[k] = val
		case float64:
			req.Params[k] = strconv.FormatFloat(val, 'f', -1, 64)
		case int64:
			req.Params[k] = strconv.FormatInt(val, 10)
		case bool:
			req.Params[k] = strconv.FormatBool(val)
		}
	}

	if upload != nil {
		req.File = &chunkupload.UploadedChunk{
			OriginalName: upload.Name,
			ContentType:  upload.ContentType(),
			Size:         upload.Size,
			Open: func() (io.ReadCloser, error) {
				// Reject symlinks on temp file path by checking Lstat before opening.
				info, lstatErr := os.Lstat(upload.Path())
				if lstatErr != nil {
					return nil, lstatErr
				}
				if !info.Mode().IsRegular() {
					return nil, fmt.Errorf("%w: upload temporary file is not a regular file", chunkupload.ErrUploadFailed)
				}
				return upload.Open()
			},
		}
	}

	return req, nil
}

// NewReceiver constructs a [*chunkupload.FileReceiver] bound to r and the
// application's configured [Package] storage and handler factory.
//
// It tightens r's framework upload limits via [ApplyRequestLimits] before
// reading the multipart body. Pass fileField as the multipart field name (for
// example "file"), or "" to select the first uploaded file (matching PHP's
// FileReceiver container binding).
func NewReceiver(r *web.Request, fileField string, opts ...chunkupload.ReceiverOption) (*chunkupload.FileReceiver, error) {
	if r == nil {
		return nil, chunkupload.ErrMissingFile
	}
	ApplyRequestLimits(r, ConfigFrom(r))

	cs, err := StorageFrom(r)
	if err != nil {
		return nil, err
	}
	req, err := ExtractRequest(r, fileField)
	if err != nil {
		return nil, err
	}
	allOpts := make([]chunkupload.ReceiverOption, 0, len(opts)+1)
	allOpts = append(allOpts, chunkupload.WithHandlerFactory(FactoryFrom(r)))
	allOpts = append(allOpts, opts...)
	return chunkupload.NewFileReceiver(req, cs, allOpts...)
}

// Receive is a convenience wrapper that builds a receiver from r and calls
// [chunkupload.FileReceiver.Receive].
func Receive(r *web.Request, fileField string, opts ...chunkupload.ReceiverOption) (*chunkupload.SaveResult, error) {
	recv, err := NewReceiver(r, fileField, opts...)
	if err != nil {
		return nil, err
	}
	return recv.Receive(r.Context())
}

// HasChunk checks whether the chunk described by r's query/form parameters has
// already been stored (for Resumable.js and Flow.js GET chunk-existence checks).
//
// Pass optional ownerID via [HasChunkForOwner] when routes bind uploads to an
// authenticated user via [chunkupload.WithOwnerID].
func HasChunk(r *web.Request, originalName string) (bool, error) {
	return HasChunkForOwner(r, originalName, "")
}

// HasChunkForOwner checks whether the chunk described by r has already been
// stored for an upload bound to ownerID (matching [chunkupload.WithOwnerID]).
//
// For GET and HEAD requests, HasChunkForOwner reads only headers and URL query
// parameters without binding a request body; for other methods it applies
// package request limits via [ApplyRequestLimits] before reading form fields.
func HasChunkForOwner(r *web.Request, originalName, ownerID string) (bool, error) {
	if r == nil {
		return false, chunkupload.ErrMissingFile
	}
	cs, err := StorageFrom(r)
	if err != nil {
		return false, err
	}
	var req *chunkupload.Request
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		req, err = extractHeadersAndQuery(r)
	} else {
		ApplyRequestLimits(r, ConfigFrom(r))
		req, err = ExtractRequest(r, "")
	}
	if err != nil {
		return false, err
	}
	req.OwnerID = ownerID
	return chunkupload.HasChunk(r.Context(), req, originalName, cs, FactoryFrom(r))
}

func extractHeadersAndQuery(r *web.Request) (*chunkupload.Request, error) {
	if vals := r.Header.Values(chunkupload.HeaderContentRange); len(vals) > 1 {
		return nil, fmt.Errorf("%w: duplicate Content-Range headers", chunkupload.ErrInvalidContentRange)
	}
	req := &chunkupload.Request{
		Headers:   make(map[string]string, len(r.Header)),
		Params:    make(map[string]string),
		ClientIP:  r.IP(),
		UserAgent: r.Header.Get("User-Agent"),
	}
	for k, vals := range r.Header {
		if len(vals) > 0 {
			req.Headers[strings.ToLower(k)] = vals[0]
		}
	}
	if r.HasSession() {
		req.SessionID = r.Session().ID()
	}
	if r.URL != nil {
		for k, vals := range r.URL.Query() {
			if len(vals) > 0 {
				req.Params[k] = vals[len(vals)-1]
			}
		}
	}
	return req, nil
}

// Response builds a JSON [*web.Response] matching the response shape expected
// by the detected frontend upload library (HTTP 200).
func Response(save *chunkupload.SaveResult) *web.Response {
	return web.JSON(save.Response())
}

// ErrorResponse renders a safe public JSON error response with the appropriate
// HTTP status code without leaking internal filesystem paths or raw OS errors.
func ErrorResponse(err error) *web.Response {
	res := web.JSON(map[string]any{
		"status":  false,
		"message": publicErrorMessage(err),
	})
	res.Status = chunkupload.HTTPStatus(err)
	return res
}

func isPayloadTooLarge(err error) bool {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		return true
	}
	var withStatus interface {
		error
		StatusCode() int
	}
	return errors.As(err, &withStatus) && withStatus.StatusCode() == http.StatusRequestEntityTooLarge
}

func publicErrorMessage(err error) string {
	switch {
	case errors.Is(err, chunkupload.ErrMissingFile):
		return "The request is missing a file."
	case errors.Is(err, chunkupload.ErrInvalidChunkParams):
		return "The chunk parameters are invalid."
	case errors.Is(err, chunkupload.ErrContentRangeTooLarge):
		return "The Content-Range value is too large."
	case errors.Is(err, chunkupload.ErrInvalidContentRange):
		return "The Content-Range header is invalid."
	case errors.Is(err, chunkupload.ErrChunkSizeExceeded):
		return "The uploaded chunk exceeds the maximum allowed size."
	case errors.Is(err, chunkupload.ErrTotalSizeExceeded):
		return "The upload exceeds the maximum allowed total size."
	case errors.Is(err, chunkupload.ErrChunkCountExceeded):
		return "The upload exceeds the maximum allowed chunk count."
	case errors.Is(err, chunkupload.ErrInvalidUploadID):
		return "The upload identifier is invalid."
	case errors.Is(err, chunkupload.ErrAlreadyMerged):
		return "The upload has already been completed."
	case errors.Is(err, chunkupload.ErrMissingChunkFiles):
		return "One or more upload chunks are missing."
	case errors.Is(err, chunkupload.ErrInvalidPath):
		return "The storage path is invalid."
	default:
		return "The chunk upload could not be processed."
	}
}
