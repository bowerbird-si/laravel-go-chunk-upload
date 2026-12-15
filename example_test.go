package chunkupload_test

import (
	"fmt"

	"github.com/bowerbird-si/laravel-go-chunk-upload"
)

// The quick start: the README shows this example, and CI runs it.
func Example() {
	fmt.Println(chunkupload.Version != "")
	// Output: true
}
