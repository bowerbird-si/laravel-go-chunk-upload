package laravelchunkupload

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/schedule"
	"go.laravel.com/storage"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

// Package installs chunked file upload handling, the uploads:clear console
// command, and optional scheduled stale-chunk cleanup into a Laravel for Go
// application.
//
// Its zero value installs defaults matching config/chunk-upload.php. Register
// builds fresh per-application state so one Package value can be shared across
// parallel tests.
//
// PHP equivalent: Pion\Laravel\ChunkUpload\Providers\ChunkUploadServiceProvider.
type Package struct {
	configure []func(cfg *Config)
}

// New returns a [*Package]. Each configure callback runs after CHUNK_UPLOAD_*
// environment variables have been read:
//
//	laravel.Options{
//		Packages: []laravel.Package{
//			laravelchunkupload.New(func(cfg *laravelchunkupload.Config) {
//				cfg.Limits.MaxTotalSize = 200 << 20
//			}),
//		},
//	}
func New(configure ...func(cfg *Config)) *Package {
	return &Package{configure: slices.Clone(configure)}
}

// Register installs the validated chunk upload service, the uploads:clear
// command, and (when ScheduleEnabled is true) the scheduled clear task.
func (p *Package) Register(app *laravel.Registrar) error {
	if p == nil {
		return errors.New("laravelchunkupload: package is nil; construct it with New")
	}

	cfg := DefaultConfig()
	cfg.readFrom(app.Env())
	if err := app.Env().Err(); err != nil {
		return fmt.Errorf("laravelchunkupload: %w", err)
	}
	for _, change := range p.configure {
		if change != nil {
			change(&cfg)
		}
	}

	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("laravelchunkupload: %w", err)
	}

	diskCfg, ok := app.Config().Filesystems.Disks[cfg.Disk]
	if !ok {
		return fmt.Errorf("laravelchunkupload: %w: disk %q is not defined in config.Filesystems.Disks", chunkupload.ErrInvalidConfig, cfg.Disk)
	}

	coreCfg := cfg.ToCoreConfig()

	// For local filesystem disks, anchor chunk operations in a verified os.Root
	// LocalStore under the disk's configured Root so symlink components in
	// ChunksDir are rejected, DeleteDir uses atomic rmdir, and upload locks use
	// persistent cross-process flock stripes shared across workers and uploads:clear.
	var localStore *chunkupload.LocalStore
	if localDisk, isLocal := diskCfg.(config.LocalDisk); isLocal {
		localRoot := localDisk.Root
		if localRoot != "" && !filepath.IsAbs(localRoot) && app.Config().App.BasePath != "" {
			localRoot = filepath.Join(app.Config().App.BasePath, localRoot)
		}
		if localRoot == "" {
			return fmt.Errorf("laravelchunkupload: %w: local disk %q has an empty Root", chunkupload.ErrInvalidConfig, cfg.Disk)
		}
		var err error
		localStore, err = chunkupload.NewLocalStore(localRoot, coreCfg.ChunksDir)
		if err != nil {
			return fmt.Errorf("laravelchunkupload: %w", err)
		}
	}

	svc := &service{
		config:     cfg,
		coreCfg:    coreCfg,
		factory:    cfg.BuildFactory(),
		locks:      newLockTable(),
		localStore: localStore,
	}

	app.Services(svc)
	app.Commands(&ClearChunksCommand{})

	if cfg.ScheduleEnabled {
		cronExpr := strings.TrimSpace(cfg.ScheduleCron)
		if cronExpr == "" {
			cronExpr = "* * * * *"
		}
		app.Schedule(func(_ context.Context, s *schedule.Schedule) {
			s.Command("uploads:clear").Cron(cronExpr)
		})
	}

	return nil
}

type service struct {
	config     Config
	coreCfg    chunkupload.Config
	factory    *chunkupload.HandlerFactory
	locks      *lockTable
	localStore *chunkupload.LocalStore
}

func serviceFrom(ctx context.Context) *service {
	return laravel.ServicesOf[*service](ctx)
}

// ConfigFrom returns a copy of the application's validated [Config].
func ConfigFrom(ctx context.Context) Config {
	return serviceFrom(ctx).config
}

// FactoryFrom returns a clone of the application's configured [*chunkupload.HandlerFactory].
func FactoryFrom(ctx context.Context) *chunkupload.HandlerFactory {
	return serviceFrom(ctx).factory.Clone()
}

// StorageFrom resolves the application's configured chunk storage disk into a
// [*chunkupload.ChunkStorage].
//
// When the configured disk is a [config.LocalDisk], StorageFrom uses an
// [chunkupload.LocalStore] anchored at the disk's root directory with verified
// symlink-free chunks containment, atomic rmdir cleanup, and cross-process flock
// upload locking on Unix. For remote object disks (such as S3 or CloudDisk),
// StorageFrom adapts the Laravel [*storage.Disk] via [DiskStore] using
// single-process upload locking.
//
// PHP equivalent: ChunkStorage::storage().
func StorageFrom(ctx context.Context) (*chunkupload.ChunkStorage, error) {
	svc := serviceFrom(ctx)
	var store chunkupload.Store
	if svc.localStore != nil {
		store = svc.localStore
	} else {
		disk := storage.From(ctx).Disk(svc.config.Disk)
		var err error
		store, err = newDiskStoreWithLocks(disk, svc.coreCfg.ChunksDir, svc.locks)
		if err != nil {
			return nil, err
		}
	}
	cs, err := chunkupload.NewChunkStorage(store, svc.coreCfg)
	if err != nil {
		return nil, err
	}
	if svc.config.Now != nil {
		cs.WithClock(svc.config.Now)
	}
	return cs, nil
}
