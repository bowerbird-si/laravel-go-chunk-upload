package chunkupload_test

import (
	"context"
	"fmt"
	"os"

	chunkupload "github.com/bowerbird-si/laravel-go-chunk-upload"
)

func ExampleFileReceiver() {
	baseDir, err := os.MkdirTemp("", "chunkupload-example-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(baseDir)

	cfg := chunkupload.DefaultConfig()
	store, err := chunkupload.NewLocalStore(baseDir, cfg.ChunksDir)
	if err != nil {
		panic(err)
	}
	storage, err := chunkupload.NewChunkStorage(store, cfg)
	if err != nil {
		panic(err)
	}

	ctx := context.Background()
	chunks := [][]byte{[]byte("hello "), []byte("world")}
	for i, data := range chunks {
		req := &chunkupload.Request{
			Params: map[string]string{
				"dzuuid":            "example-upload-001",
				"dzchunkindex":      fmt.Sprintf("%d", i),
				"dztotalchunkcount": "2",
			},
			SessionID: "example-session",
			File:      chunkupload.NewBytesChunk("greeting.txt", "text/plain", data),
		}
		receiver, err := chunkupload.NewFileReceiver(req, storage)
		if err != nil {
			panic(err)
		}
		save, err := receiver.Receive(ctx)
		if err != nil {
			panic(err)
		}
		if save.IsFinished() {
			content, err := save.File().ReadAll(ctx, 1024)
			if err != nil {
				panic(err)
			}
			_ = save.File().Remove(ctx)
			fmt.Printf("finished (%d%%): %s\n", save.PercentageDone(), string(content))
		} else {
			fmt.Printf("chunk %d (%d%%)\n", i+1, save.PercentageDone())
		}
	}
	// Output:
	// chunk 1 (50%)
	// finished (100%): hello world
}
