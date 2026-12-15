package laravelchunkupload

import (
	"context"
	"fmt"

	"go.laravel.com/console"
)

// ClearChunksCommand removes stale `.part` files from the configured chunk
// storage directory and prunes empty upload subdirectories left behind.
//
// PHP equivalent: Pion\Laravel\ChunkUpload\Commands\ClearChunksCommand (`uploads:clear`).
type ClearChunksCommand struct{}

// Name returns the console command name ("uploads:clear").
func (*ClearChunksCommand) Name() string { return "uploads:clear" }

// Description returns the console command summary.
func (*ClearChunksCommand) Description() string {
	return "Clears the chunks upload directory. Deletes only .part objects."
}

// Run executes stale chunk cleanup against the application's configured chunk storage.
func (*ClearChunksCommand) Run(ctx context.Context, c *console.Console) error {
	cs, err := StorageFrom(ctx)
	if err != nil {
		return err
	}

	res, err := cs.Clear(ctx)
	if err != nil {
		return err
	}

	if res.Found == 0 {
		c.Warn("Chunks: no old files")
		return nil
	}

	for _, fail := range res.Failed {
		// Emit only the relative chunk path and sanitized category, never raw OS paths.
		c.Errorf("> chunk not deleted: %s (%s)", fail.Path, publicErrorMessage(fail.Err))
	}

	noun := "files"
	if res.Deleted == 1 {
		noun = "file"
	}
	c.Infof("Chunks: cleared %d %s", res.Deleted, noun)

	if len(res.Failed) > 0 {
		return fmt.Errorf("laravelchunkupload: failed to delete %d stale chunk %s", len(res.Failed), noun)
	}
	return nil
}
