package chunkupload

import (
	"errors"
	"fmt"
	"net/http"
)

// Sentinel errors returned by chunkupload operations. Callers should inspect
// errors with [errors.Is].
var (
	// ErrMissingFile reports that the request did not contain an uploaded file.
	// PHP equivalent: Pion\Laravel\ChunkUpload\Exceptions\UploadMissingFileException.
	ErrMissingFile = errors.New("chunkupload: request is missing a file")

	// ErrUploadFailed reports that the incoming upload failed before chunk handling.
	// PHP equivalent: Pion\Laravel\ChunkUpload\Exceptions\UploadFailedException.
	ErrUploadFailed = errors.New("chunkupload: upload failed")

	// ErrInvalidChunkParams reports malformed or inconsistent chunk parameters.
	// PHP equivalent: Pion\Laravel\ChunkUpload\Exceptions\ChunkInvalidValueException.
	ErrInvalidChunkParams = errors.New("chunkupload: chunk parameters are invalid")

	// ErrContentRangeTooLarge reports a Content-Range numeric value that overflows 64-bit bounds.
	// PHP equivalent: Pion\Laravel\ChunkUpload\Exceptions\ContentRangeValueToLargeException.
	ErrContentRangeTooLarge = errors.New("chunkupload: content-range value is too large")

	// ErrInvalidContentRange reports a malformed, inverted, out-of-range, gapped,
	// overlapping, or payload-length-mismatched Content-Range header.
	ErrInvalidContentRange = errors.New("chunkupload: invalid content-range")

	// ErrChunkSizeExceeded reports a chunk whose declared or actual size exceeds Limits.MaxChunkSize.
	ErrChunkSizeExceeded = errors.New("chunkupload: chunk size exceeds maximum limit")

	// ErrTotalSizeExceeded reports an upload whose declared or accumulated size exceeds Limits.MaxTotalSize.
	ErrTotalSizeExceeded = errors.New("chunkupload: total upload size exceeds maximum limit")

	// ErrChunkCountExceeded reports a chunk count or chunk index exceeding Limits.MaxChunks.
	ErrChunkCountExceeded = errors.New("chunkupload: chunk count exceeds maximum limit")

	// ErrInvalidUploadID reports a missing, overly long, or disallowed upload identifier.
	ErrInvalidUploadID = errors.New("chunkupload: invalid upload identifier")

	// ErrInvalidPath reports an unsafe or escaping storage path.
	ErrInvalidPath = errors.New("chunkupload: invalid storage path")

	// ErrChunkSave reports a failure while saving or merging chunk data.
	// PHP equivalent: Pion\Laravel\ChunkUpload\Exceptions\ChunkSaveException.
	ErrChunkSave = errors.New("chunkupload: failed to save chunk")

	// ErrMissingChunkFiles reports that one or more expected chunks were missing during merge.
	// PHP equivalent: Pion\Laravel\ChunkUpload\Exceptions\MissingChunkFilesException.
	ErrMissingChunkFiles = errors.New("chunkupload: missing chunk files for merge")

	// ErrAlreadyMerged reports that an upload has already been finalized and merged.
	ErrAlreadyMerged = errors.New("chunkupload: upload has already been merged")

	// ErrInvalidConfig reports invalid Config or Limits values.
	ErrInvalidConfig = errors.New("chunkupload: invalid configuration")
)

// Error is a structured error returned by chunkupload operations. It unwraps to
// both its sentinel Kind and any underlying cause.
type Error struct {
	// Kind is one of the package sentinel errors (matched via errors.Is).
	Kind error
	// Op is the logical operation that failed (for example "detect", "save", "merge", "clear").
	Op string
	// Message describes the failure without including raw upload bytes or host filesystem paths.
	Message string
	// StatusCode is the suggested HTTP status code (for example 400, 409, 413, 416, 500).
	StatusCode int
	// Err is the underlying cause, if any.
	Err error
}

// Error formats the error for diagnostics without leaking sensitive payloads.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		if e.Op != "" {
			return fmt.Sprintf("chunkupload %s: %s", e.Op, e.Message)
		}
		return "chunkupload: " + e.Message
	}
	if e.Kind != nil {
		return e.Kind.Error()
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "chunkupload: unknown error"
}

// Unwrap returns the sentinel Kind and underlying Err so errors.Is and
// errors.As match both.
func (e *Error) Unwrap() []error {
	if e == nil {
		return nil
	}
	var errs []error
	if e.Kind != nil {
		errs = append(errs, e.Kind)
	}
	if e.Err != nil {
		errs = append(errs, e.Err)
	}
	return errs
}

// HTTPStatus returns the suggested HTTP status code for err, defaulting to
// 500 Internal Server Error for unclassified errors.
func HTTPStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	var ce *Error
	if errors.As(err, &ce) && ce.StatusCode != 0 {
		return ce.StatusCode
	}
	switch {
	case errors.Is(err, ErrMissingFile),
		errors.Is(err, ErrInvalidChunkParams),
		errors.Is(err, ErrInvalidUploadID),
		errors.Is(err, ErrInvalidPath):
		return http.StatusBadRequest
	case errors.Is(err, ErrContentRangeTooLarge),
		errors.Is(err, ErrInvalidContentRange):
		return http.StatusRequestedRangeNotSatisfiable
	case errors.Is(err, ErrChunkSizeExceeded),
		errors.Is(err, ErrTotalSizeExceeded),
		errors.Is(err, ErrChunkCountExceeded):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, ErrAlreadyMerged):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

func newError(kind error, op, msg string, status int, cause error) *Error {
	return &Error{
		Kind:       kind,
		Op:         op,
		Message:    msg,
		StatusCode: status,
		Err:        cause,
	}
}
