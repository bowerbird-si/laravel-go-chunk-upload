//go:build !unix

package chunkupload

import "os"

func flockFile(*os.File) error {
	return nil
}

func funlockFile(*os.File) error {
	return nil
}
