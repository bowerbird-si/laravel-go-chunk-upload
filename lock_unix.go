//go:build unix

package chunkupload

import (
	"context"
	"errors"
	"os"
	"syscall"
	"time"
)

// LocalStoreCrossProcessLock reports whether [LocalStore.Lock] enforces
// cross-process advisory file locks on the current operating system.
const LocalStoreCrossProcessLock = true

func flockFile(ctx context.Context, f *os.File) error {
	backoff := 2 * time.Millisecond
	const maxBackoff = 20 * time.Millisecond

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func funlockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}
