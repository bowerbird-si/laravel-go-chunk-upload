//go:build !unix

package chunkupload

import (
	"context"
	"os"
)

// LocalStoreCrossProcessLock reports whether [LocalStore.Lock] enforces
// cross-process advisory file locks on the current operating system.
// On non-Unix platforms [LocalStore] enforces single-process locking only.
const LocalStoreCrossProcessLock = false

func flockFile(ctx context.Context, _ *os.File) error {
	return ctx.Err()
}

func funlockFile(*os.File) error {
	return nil
}
