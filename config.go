package chunkupload

import (
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Default configuration values matching pion/laravel-chunk-upload config/chunk-upload.php
// together with bounded security quotas.
const (
	// DefaultChunksDir is the default folder inside the storage disk for chunk files.
	// PHP equivalent: config('chunk-upload.storage.chunks').
	DefaultChunksDir = "chunks"

	// DefaultDiskName is the default storage disk name.
	// PHP equivalent: config('chunk-upload.storage.disk').
	DefaultDiskName = "local"

	// DefaultClearTimestamp is the default relative cutoff for stale chunk deletion.
	// PHP equivalent: config('chunk-upload.clear.timestamp').
	DefaultClearTimestamp = "-3 HOURS"

	// DefaultScheduleEnabled is whether scheduled stale chunk clearing is enabled by default.
	// PHP equivalent: config('chunk-upload.clear.schedule.enabled').
	DefaultScheduleEnabled = true

	// DefaultScheduleCron is the default cron expression for scheduled stale chunk clearing.
	// PHP equivalent: config('chunk-upload.clear.schedule.cron').
	DefaultScheduleCron = "25 * * * *"

	// DefaultUseSessionForName controls whether chunk names include the session ID by default.
	// PHP equivalent: config('chunk-upload.chunk.name.use.session').
	DefaultUseSessionForName = true

	// DefaultUseBrowserInfoForName controls whether chunk names include IP + User-Agent by default.
	// PHP equivalent: config('chunk-upload.chunk.name.use.browser').
	DefaultUseBrowserInfoForName = false

	// DefaultLoggingEnabled controls whether parallel chunk/merge debug logs are emitted.
	// PHP equivalent: config('chunk-upload.logging.enabled').
	DefaultLoggingEnabled = false

	// DefaultParallelPollTimeout matches PHP ParallelSave's 500ms wait on the final chunk.
	DefaultParallelPollTimeout = 500 * time.Millisecond

	// DefaultParallelPollInterval matches PHP ParallelSave's 100ms polling interval.
	DefaultParallelPollInterval = 100 * time.Millisecond

	// DefaultMaxChunkSize is the default maximum size of a single uploaded chunk (10 MiB).
	DefaultMaxChunkSize int64 = 10 << 20

	// DefaultMaxTotalSize is the default maximum assembled file size (500 MiB).
	DefaultMaxTotalSize int64 = 500 << 20

	// HardMaxByteLimit is the maximum accepted value for MaxChunkSize and MaxTotalSize,
	// leaving safe headroom below math.MaxInt64 for multipart framing overhead.
	HardMaxByteLimit int64 = math.MaxInt64 - (64 << 20)

	// DefaultMaxChunks is the default maximum number of chunks per upload.
	DefaultMaxChunks = 1000

	// HardMaxChunks is the upper bound accepted for Limits.MaxChunks.
	HardMaxChunks = 100_000

	// DefaultMaxIdentifierLength bounds client-supplied upload identifiers before hashing.
	DefaultMaxIdentifierLength = 128

	// DefaultMaxFilenameLength bounds client-supplied original filenames.
	DefaultMaxFilenameLength = 255
)

// Limits enforces resource quotas before chunk data is written or merged.
type Limits struct {
	// MaxChunkSize is the maximum allowed size in bytes of a single chunk.
	MaxChunkSize int64

	// MaxTotalSize is the maximum allowed total size in bytes of an assembled upload.
	MaxTotalSize int64

	// MaxChunks is the maximum allowed number of chunks in a single upload.
	MaxChunks int

	// MaxIdentifierLength is the maximum byte length allowed for client upload identifiers.
	MaxIdentifierLength int

	// MaxFilenameLength is the maximum byte length allowed for client original filenames.
	MaxFilenameLength int
}

// DefaultLimits returns conservative security quotas for untrusted uploads.
func DefaultLimits() Limits {
	return Limits{
		MaxChunkSize:        DefaultMaxChunkSize,
		MaxTotalSize:        DefaultMaxTotalSize,
		MaxChunks:           DefaultMaxChunks,
		MaxIdentifierLength: DefaultMaxIdentifierLength,
		MaxFilenameLength:   DefaultMaxFilenameLength,
	}
}

// Validate checks that every quota in l is positive, bounded below
// [HardMaxByteLimit], and internally consistent.
func (l Limits) Validate() error {
	if l.MaxChunkSize <= 0 || l.MaxChunkSize > HardMaxByteLimit {
		return newError(ErrInvalidConfig, "config", "MaxChunkSize must be positive and within safe bounds", http.StatusInternalServerError, nil)
	}
	if l.MaxTotalSize <= 0 || l.MaxTotalSize > HardMaxByteLimit {
		return newError(ErrInvalidConfig, "config", "MaxTotalSize must be positive and within safe bounds", http.StatusInternalServerError, nil)
	}
	if l.MaxTotalSize < l.MaxChunkSize {
		return newError(ErrInvalidConfig, "config", "MaxTotalSize must be greater than or equal to MaxChunkSize", http.StatusInternalServerError, nil)
	}
	if l.MaxChunks < 1 || l.MaxChunks > HardMaxChunks {
		return newError(ErrInvalidConfig, "config", fmt.Sprintf("MaxChunks must be between 1 and %d", HardMaxChunks), http.StatusInternalServerError, nil)
	}
	if l.MaxIdentifierLength < 1 || l.MaxIdentifierLength > 1024 {
		return newError(ErrInvalidConfig, "config", "MaxIdentifierLength must be between 1 and 1024", http.StatusInternalServerError, nil)
	}
	if l.MaxFilenameLength < 1 || l.MaxFilenameLength > 4096 {
		return newError(ErrInvalidConfig, "config", "MaxFilenameLength must be between 1 and 4096", http.StatusInternalServerError, nil)
	}
	return nil
}

// Config holds the core chunk upload settings.
// PHP equivalent: Pion\Laravel\ChunkUpload\Config\AbstractConfig and config/chunk-upload.php.
type Config struct {
	// ChunksDir is the relative directory inside the storage root where chunks are stored.
	// PHP equivalent: config('chunk-upload.storage.chunks') (default "chunks").
	ChunksDir string

	// DiskName is the logical storage disk name used by framework adapters.
	// PHP equivalent: config('chunk-upload.storage.disk') (default "local").
	DiskName string

	// ClearTimestamp is the relative age expression for stale chunk cleanup.
	// PHP equivalent: config('chunk-upload.clear.timestamp') (default "-3 HOURS").
	ClearTimestamp string

	// ClearMaxAge optionally overrides ClearTimestamp with a positive Go duration.
	// When set, files modified strictly before now.Add(-ClearMaxAge) are considered stale.
	ClearMaxAge time.Duration

	// ScheduleEnabled reports whether automatic scheduled cleanup is enabled.
	// PHP equivalent: config('chunk-upload.clear.schedule.enabled') (default true).
	ScheduleEnabled bool

	// ScheduleCron is the cron expression used when ScheduleEnabled is true.
	// PHP equivalent: config('chunk-upload.clear.schedule.cron') (default "25 * * * *").
	ScheduleCron string

	// UseSessionForName includes the active session ID in the chunk key.
	// When no session is active on the request, naming falls back to browser info
	// (matching PHP AbstractHandler::createChunkFileName).
	// PHP equivalent: config('chunk-upload.chunk.name.use.session') (default true).
	UseSessionForName bool

	// UseBrowserInfoForName includes a hash of client IP and User-Agent in the chunk key.
	// PHP equivalent: config('chunk-upload.chunk.name.use.browser') (default false).
	UseBrowserInfoForName bool

	// LoggingEnabled enables structured debug/info logs for parallel chunk and merge events.
	// PHP equivalent: config('chunk-upload.logging.enabled') (default false).
	LoggingEnabled bool

	// Logger receives structured events when LoggingEnabled is true. If nil, [slog.Default] is used.
	Logger *slog.Logger

	// ParallelPollTimeout bounds how long a handler with RequiresFinalChunkOnLastChunk()
	// waits for sibling parallel chunks to finish arriving on the last chunk request.
	ParallelPollTimeout time.Duration

	// ParallelPollInterval sets the interval between checks during ParallelPollTimeout.
	ParallelPollInterval time.Duration

	// Limits bounds chunk size, total upload size, chunk count, and client metadata lengths.
	Limits Limits
}

// DefaultConfig returns a Config matching pion/laravel-chunk-upload's defaults
// together with [DefaultLimits].
func DefaultConfig() Config {
	return Config{
		ChunksDir:             DefaultChunksDir,
		DiskName:              DefaultDiskName,
		ClearTimestamp:        DefaultClearTimestamp,
		ScheduleEnabled:       DefaultScheduleEnabled,
		ScheduleCron:          DefaultScheduleCron,
		UseSessionForName:     DefaultUseSessionForName,
		UseBrowserInfoForName: DefaultUseBrowserInfoForName,
		LoggingEnabled:        DefaultLoggingEnabled,
		ParallelPollTimeout:   DefaultParallelPollTimeout,
		ParallelPollInterval:  DefaultParallelPollInterval,
		Limits:                DefaultLimits(),
	}
}

// Validate checks every field in c and fails closed on unsafe paths, invalid
// clear timestamps, or invalid quotas.
func (c Config) Validate() error {
	if _, err := SanitizeChunksDir(c.ChunksDir); err != nil {
		return newError(ErrInvalidConfig, "config", err.Error(), http.StatusInternalServerError, err)
	}
	if strings.TrimSpace(c.DiskName) == "" {
		return newError(ErrInvalidConfig, "config", "DiskName must not be empty", http.StatusInternalServerError, nil)
	}
	if err := c.Limits.Validate(); err != nil {
		return err
	}
	if c.ParallelPollTimeout < 0 {
		return newError(ErrInvalidConfig, "config", "ParallelPollTimeout must not be negative", http.StatusInternalServerError, nil)
	}
	if c.ParallelPollInterval < 0 {
		return newError(ErrInvalidConfig, "config", "ParallelPollInterval must not be negative", http.StatusInternalServerError, nil)
	}
	if c.ClearMaxAge < 0 {
		return newError(ErrInvalidConfig, "config", "ClearMaxAge must not be negative", http.StatusInternalServerError, nil)
	}
	if c.ClearMaxAge == 0 {
		now := time.Unix(1_700_000_000, 0).UTC()
		cutoff, err := ParseClearTimestamp(c.ClearTimestamp, now)
		if err != nil {
			return newError(ErrInvalidConfig, "config", fmt.Sprintf("invalid ClearTimestamp %q", c.ClearTimestamp), http.StatusInternalServerError, err)
		}
		if cutoff.After(now) {
			return newError(ErrInvalidConfig, "config", "ClearTimestamp must not point into the future", http.StatusInternalServerError, nil)
		}
	}
	return nil
}

// ClearCutoff computes the stale-file cutoff timestamp relative to now.
func (c Config) ClearCutoff(now time.Time) (time.Time, error) {
	if c.ClearMaxAge > 0 {
		return now.Add(-c.ClearMaxAge), nil
	}
	return ParseClearTimestamp(c.ClearTimestamp, now)
}

// String formats non-sensitive fields for diagnostics.
func (c Config) String() string {
	return fmt.Sprintf(
		"chunkupload.Config{ChunksDir:%q, DiskName:%q, ClearTimestamp:%q, ScheduleEnabled:%t, ScheduleCron:%q, UseSession:%t, UseBrowser:%t, Logging:%t, MaxChunkSize:%d, MaxTotalSize:%d, MaxChunks:%d}",
		c.ChunksDir, c.DiskName, c.ClearTimestamp, c.ScheduleEnabled, c.ScheduleCron,
		c.UseSessionForName, c.UseBrowserInfoForName, c.LoggingEnabled,
		c.Limits.MaxChunkSize, c.Limits.MaxTotalSize, c.Limits.MaxChunks,
	)
}

// GoString formats non-sensitive fields.
func (c Config) GoString() string { return c.String() }

// LogValue formats non-sensitive fields for log/slog.
func (c Config) LogValue() slog.Value { return slog.StringValue(c.String()) }

// SanitizeChunksDir validates and normalizes a relative chunks directory path.
// It rejects empty paths, absolute paths, Windows drive prefixes, backslashes,
// NUL or control characters, "." or ".." segments, and trailing-dot segments.
func SanitizeChunksDir(dir string) (string, error) {
	if dir == "" {
		return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory must not be empty", http.StatusBadRequest, nil)
	}
	if strings.ContainsRune(dir, '\\') {
		return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory must use forward slashes", http.StatusBadRequest, nil)
	}
	for _, r := range dir {
		if r == 0 || unicode.Is(unicode.C, r) {
			return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory contains disallowed control characters", http.StatusBadRequest, nil)
		}
	}
	if strings.HasPrefix(dir, "/") || (len(dir) >= 2 && dir[1] == ':') {
		return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory must be relative", http.StatusBadRequest, nil)
	}
	trimmed := strings.TrimRight(dir, "/")
	if trimmed == "" {
		return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory must not be root", http.StatusBadRequest, nil)
	}
	segments := strings.Split(trimmed, "/")
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." {
			return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory contains invalid path segment", http.StatusBadRequest, nil)
		}
		if strings.HasSuffix(seg, ".") {
			return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory segment must not end with a dot", http.StatusBadRequest, nil)
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "../") {
		return "", newError(ErrInvalidPath, "chunks-dir", "chunks directory escapes root", http.StatusBadRequest, nil)
	}
	return cleaned, nil
}

// ParseClearTimestamp evaluates a PHP strtotime-style relative time expression
// such as "-3 HOURS", "-30 minutes", "-1 day -2 hours", "-1 day 2 hours"
// (where unsigned terms are positive, matching PHP strtotime), or a Go duration
// string such as "-3h" relative to now.
func ParseClearTimestamp(expr string, now time.Time) (time.Time, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", "clear timestamp must not be empty", http.StatusInternalServerError, nil)
	}
	if len(trimmed) > 128 {
		return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", "clear timestamp expression is too long", http.StatusInternalServerError, nil)
	}
	if strings.EqualFold(trimmed, "now") {
		return now, nil
	}

	// Support Go durations like "-3h" or "-30m" directly when no whitespace is present.
	if !strings.ContainsAny(trimmed, " \t\r\n") {
		if d, err := time.ParseDuration(trimmed); err == nil {
			const maxOffset = 100 * 365 * 24 * time.Hour
			if d > maxOffset || d < -maxOffset {
				return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", "offset exceeds safe bounds", http.StatusInternalServerError, nil)
			}
			return now.Add(d), nil
		}
	}

	tokens := strings.Fields(trimmed)
	if len(tokens) == 0 || len(tokens)%2 != 0 {
		return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", "expected '<signed-number> <unit>' pairs", http.StatusInternalServerError, nil)
	}

	const maxOffset = 100 * 365 * 24 * time.Hour // 100 years safety bound
	var total time.Duration
	for i := 0; i < len(tokens); i += 2 {
		numTok := tokens[i]
		unitTok := strings.ToLower(tokens[i+1])

		// Each term carries its own sign (unsigned terms are positive, matching PHP strtotime).
		val, err := strconv.ParseInt(numTok, 10, 64)
		if err != nil {
			return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", fmt.Sprintf("invalid offset value %q", numTok), http.StatusInternalServerError, err)
		}

		var unit time.Duration
		switch unitTok {
		case "s", "sec", "secs", "second", "seconds":
			unit = time.Second
		case "m", "min", "mins", "minute", "minutes":
			unit = time.Minute
		case "h", "hr", "hrs", "hour", "hours":
			unit = time.Hour
		case "d", "day", "days":
			unit = 24 * time.Hour
		case "w", "wk", "wks", "week", "weeks":
			unit = 7 * 24 * time.Hour
		default:
			return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", fmt.Sprintf("unsupported time unit %q", tokens[i+1]), http.StatusInternalServerError, nil)
		}

		absVal := val
		if absVal < 0 {
			if absVal == -1<<63 {
				return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", "offset overflow", http.StatusInternalServerError, nil)
			}
			absVal = -absVal
		}
		if absVal > int64(maxOffset/unit) {
			return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", "offset exceeds safe bounds", http.StatusInternalServerError, nil)
		}
		delta := time.Duration(val) * unit
		if (delta > 0 && total > maxOffset-delta) || (delta < 0 && total < -maxOffset-delta) {
			return time.Time{}, newError(ErrInvalidConfig, "clear-timestamp", "combined offset exceeds safe bounds", http.StatusInternalServerError, nil)
		}
		total += delta
	}

	return now.Add(total), nil
}
