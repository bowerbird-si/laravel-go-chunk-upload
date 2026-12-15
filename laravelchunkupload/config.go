package laravelchunkupload

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.laravel.com/config"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

// Config holds the Laravel for Go chunk upload settings. [New] loads
// CHUNK_UPLOAD_* environment variables first, then applies each configure
// callback in order.
//
// Mirrors PHP's config/chunk-upload.php (storage.chunks, storage.disk,
// clear.timestamp, clear.schedule.enabled, clear.schedule.cron,
// chunk.name.use.session, chunk.name.use.browser, logging.enabled,
// handlers.custom, handlers.override) together with security quotas.
type Config struct {
	// ChunksDir is the relative directory inside Disk where chunk parts are stored
	// (CHUNK_UPLOAD_STORAGE_CHUNKS, default "chunks").
	// PHP equivalent: config('chunk-upload.storage.chunks').
	ChunksDir string

	// Disk is the configured Laravel filesystem disk name
	// (CHUNK_UPLOAD_STORAGE_DISK, default "local").
	// PHP equivalent: config('chunk-upload.storage.disk').
	Disk string

	// ClearTimestamp is the relative cutoff expression for stale chunk cleanup
	// (CHUNK_UPLOAD_CLEAR_TIMESTAMP, default "-3 HOURS").
	// PHP equivalent: config('chunk-upload.clear.timestamp').
	ClearTimestamp string

	// ClearMaxAge optionally overrides ClearTimestamp with a positive Go duration.
	ClearMaxAge time.Duration

	// ScheduleEnabled controls whether uploads:clear is added to the application
	// scheduler (CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED, default true).
	// PHP equivalent: config('chunk-upload.clear.schedule.enabled').
	ScheduleEnabled bool

	// ScheduleCron is the five-field cron expression for scheduled cleanup
	// (CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON, default "25 * * * *").
	// PHP equivalent: config('chunk-upload.clear.schedule.cron').
	ScheduleCron string

	// UseSessionForName includes the active session ID in chunk keys
	// (CHUNK_UPLOAD_USE_SESSION, default true). Falls back to browser info when
	// no session middleware ran on the route.
	// PHP equivalent: config('chunk-upload.chunk.name.use.session').
	UseSessionForName bool

	// UseBrowserInfoForName includes client IP + User-Agent in chunk keys
	// (CHUNK_UPLOAD_USE_BROWSER, default false).
	// PHP equivalent: config('chunk-upload.chunk.name.use.browser').
	UseBrowserInfoForName bool

	// LoggingEnabled enables debug/info logs for parallel chunk and merge events
	// (CHUNK_UPLOAD_LOGGING_ENABLED, default false).
	// PHP equivalent: config('chunk-upload.logging.enabled').
	LoggingEnabled bool

	// Logger receives structured logs when LoggingEnabled is true. If nil, [slog.Default] is used.
	Logger *slog.Logger

	// ParallelPollTimeout bounds how long Flow.js/Resumable.js final chunk
	// requests wait for sibling chunks (CHUNK_UPLOAD_PARALLEL_POLL_TIMEOUT, default 500ms).
	ParallelPollTimeout time.Duration

	// ParallelPollInterval is the polling step during ParallelPollTimeout
	// (CHUNK_UPLOAD_PARALLEL_POLL_INTERVAL, default 100ms).
	ParallelPollInterval time.Duration

	// Limits enforces chunk size, total upload size, chunk count, and metadata length quotas.
	Limits chunkupload.Limits

	// CustomHandlers appends custom handler registrations to the default handler list.
	// PHP equivalent: config('chunk-upload.handlers.custom').
	CustomHandlers []chunkupload.HandlerRegistration

	// OverrideHandlers replaces the default handler list when non-empty.
	// PHP equivalent: config('chunk-upload.handlers.override').
	OverrideHandlers []chunkupload.HandlerRegistration

	// FallbackHandler optionally overrides the default SingleUploadHandler fallback.
	FallbackHandler *chunkupload.HandlerRegistration

	// Now optionally overrides the clock used by uploads:clear (useful in tests).
	Now func() time.Time
}

// DefaultConfig returns a [Config] with defaults matching PHP's config/chunk-upload.php
// and [chunkupload.DefaultLimits].
func DefaultConfig() Config {
	core := chunkupload.DefaultConfig()
	return Config{
		ChunksDir:             core.ChunksDir,
		Disk:                  core.DiskName,
		ClearTimestamp:        core.ClearTimestamp,
		ScheduleEnabled:       core.ScheduleEnabled,
		ScheduleCron:          core.ScheduleCron,
		UseSessionForName:     core.UseSessionForName,
		UseBrowserInfoForName: core.UseBrowserInfoForName,
		LoggingEnabled:        core.LoggingEnabled,
		ParallelPollTimeout:   core.ParallelPollTimeout,
		ParallelPollInterval:  core.ParallelPollInterval,
		Limits:                core.Limits,
	}
}

// ToCoreConfig builds the framework-free [chunkupload.Config] corresponding to c.
func (c Config) ToCoreConfig() chunkupload.Config {
	return chunkupload.Config{
		ChunksDir:             c.ChunksDir,
		DiskName:              c.Disk,
		ClearTimestamp:        c.ClearTimestamp,
		ClearMaxAge:           c.ClearMaxAge,
		ScheduleEnabled:       c.ScheduleEnabled,
		ScheduleCron:          c.ScheduleCron,
		UseSessionForName:     c.UseSessionForName,
		UseBrowserInfoForName: c.UseBrowserInfoForName,
		LoggingEnabled:        c.LoggingEnabled,
		Logger:                c.Logger,
		ParallelPollTimeout:   c.ParallelPollTimeout,
		ParallelPollInterval:  c.ParallelPollInterval,
		Limits:                c.Limits,
	}
}

// BuildFactory constructs a [*chunkupload.HandlerFactory] reflecting
// OverrideHandlers, CustomHandlers, and FallbackHandler.
func (c Config) BuildFactory() *chunkupload.HandlerFactory {
	f := chunkupload.DefaultHandlerFactory()
	if len(c.OverrideHandlers) > 0 {
		f.SetHandlers(slices.Clone(c.OverrideHandlers))
	} else {
		for _, h := range c.CustomHandlers {
			f.Register(h)
		}
	}
	if c.FallbackHandler != nil {
		f.SetFallback(*c.FallbackHandler)
	}
	return f
}

// Validate checks every setting in c and fails closed on invalid paths,
// timestamps, quotas, or schedule cron expressions.
func (c Config) Validate() error {
	if err := c.ToCoreConfig().Validate(); err != nil {
		return err
	}
	if c.ScheduleEnabled && strings.TrimSpace(c.ScheduleCron) != "" {
		fields := strings.Fields(c.ScheduleCron)
		if len(fields) != 5 {
			return fmt.Errorf("%w: ScheduleCron must have 5 fields", chunkupload.ErrInvalidConfig)
		}
	}
	return nil
}

// String formats non-sensitive fields for diagnostics.
func (c Config) String() string {
	return fmt.Sprintf(
		"laravelchunkupload.Config{Disk:%q, ChunksDir:%q, ClearTimestamp:%q, ScheduleEnabled:%t, ScheduleCron:%q, UseSession:%t, UseBrowser:%t, Logging:%t}",
		c.Disk, c.ChunksDir, c.ClearTimestamp, c.ScheduleEnabled, c.ScheduleCron,
		c.UseSessionForName, c.UseBrowserInfoForName, c.LoggingEnabled,
	)
}

// GoString formats non-sensitive fields.
func (c Config) GoString() string { return c.String() }

// LogValue formats non-sensitive fields for log/slog.
func (c Config) LogValue() slog.Value { return slog.StringValue(c.String()) }

func (c *Config) readFrom(env *config.Env) {
	if env == nil {
		return
	}
	c.ChunksDir = env.String("CHUNK_UPLOAD_STORAGE_CHUNKS", c.ChunksDir)
	c.Disk = env.String("CHUNK_UPLOAD_STORAGE_DISK", c.Disk)
	c.ClearTimestamp = env.String("CHUNK_UPLOAD_CLEAR_TIMESTAMP", c.ClearTimestamp)
	c.ScheduleEnabled = env.Value("CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED", c.ScheduleEnabled, parseEnvBool)
	c.ScheduleCron = env.String("CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON", c.ScheduleCron)
	c.UseSessionForName = env.Value("CHUNK_UPLOAD_USE_SESSION", c.UseSessionForName, parseEnvBool)
	c.UseBrowserInfoForName = env.Value("CHUNK_UPLOAD_USE_BROWSER", c.UseBrowserInfoForName, parseEnvBool)
	c.LoggingEnabled = env.Value("CHUNK_UPLOAD_LOGGING_ENABLED", c.LoggingEnabled, parseEnvBool)
	c.ParallelPollTimeout = env.Value("CHUNK_UPLOAD_PARALLEL_POLL_TIMEOUT", c.ParallelPollTimeout, parseNonNegDuration)
	c.ParallelPollInterval = env.Value("CHUNK_UPLOAD_PARALLEL_POLL_INTERVAL", c.ParallelPollInterval, parsePosDuration)
	c.Limits.MaxChunkSize = env.Value("CHUNK_UPLOAD_MAX_CHUNK_SIZE", c.Limits.MaxChunkSize, parsePosInt64)
	c.Limits.MaxTotalSize = env.Value("CHUNK_UPLOAD_MAX_TOTAL_SIZE", c.Limits.MaxTotalSize, parsePosInt64)
	c.Limits.MaxChunks = env.Int("CHUNK_UPLOAD_MAX_CHUNKS", c.Limits.MaxChunks)
}

func parseEnvBool(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	default:
		return false, errors.New("isn't a boolean ('true'/'false'/'1'/'0'/'on'/'off'/'yes'/'no')")
	}
}

func parsePosInt64(raw string) (int64, error) {
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || v <= 0 {
		return 0, errors.New("isn't a positive byte count")
	}
	return v, nil
}

func parseNonNegDuration(raw string) (time.Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d < 0 {
		return 0, errors.New("isn't a non-negative Go duration")
	}
	return d, nil
}

func parsePosDuration(raw string) (time.Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d <= 0 {
		return 0, errors.New("isn't a positive Go duration")
	}
	return d, nil
}
