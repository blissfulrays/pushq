package pushq_test

// Fallback end-to-end tests with a DirectoryStore against a real pushq
// server (skipped unless PUSHQ_BIN is set). The same scenarios run with the
// S3 store in internal/e2es3.

import (
	"path/filepath"
	"testing"

	pushq "github.com/blissfulrays/pushq/sdks/go"
	"github.com/blissfulrays/pushq/sdks/go/internal/fallbacktest"
)

func TestE2EFallbackDirectoryStore(t *testing.T) {
	fallbacktest.RunE2E(t, func(t *testing.T) func() pushq.Store {
		dir := filepath.Join(t.TempDir(), "pushq-fallback")
		return func() pushq.Store {
			st, err := pushq.NewDirectoryStore(dir, pushq.DirectoryStoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			return st
		}
	})
}
