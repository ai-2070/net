package net

// The C ABI only grows. `net_compute_start_migration` is shipped, so the
// progress timeout came as a function of its own beside it. This pins both
// prototypes, in the header cgo compiles and in the one the crate ships.

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestStartMigrationPrototypes(t *testing.T) {
	want := map[string]string{
		"net_compute_start_migration": "net_compute_runtime_t* runtime, " +
			"uint64_t origin_hash, uint64_t source_node, uint64_t target_node, " +
			"uint8_t transport_identity, uint64_t retry_not_ready_ms, " +
			"net_compute_migration_handle_t** out_handle, char** err_out",
		"net_compute_start_migration_with_progress_timeout": "net_compute_runtime_t* runtime, " +
			"uint64_t origin_hash, uint64_t source_node, uint64_t target_node, " +
			"uint8_t transport_identity, uint64_t retry_not_ready_ms, " +
			"uint64_t progress_timeout_ms, " +
			"net_compute_migration_handle_t** out_handle, char** err_out",
	}
	shipped := filepath.Join("..", "net", "crates", "net", "include", "net.go.h")
	for _, path := range []string{"net.h", shipped} {
		header, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for name, params := range want {
			found := regexp.MustCompile(name + `\(([^)]*)\);`).FindSubmatch(header)
			if found == nil {
				t.Errorf("%s does not declare %s", path, name)
				continue
			}
			if got := strings.Join(strings.Fields(string(found[1])), " "); got != params {
				t.Errorf("%s: %s takes\n  %s\nwant\n  %s", path, name, got, params)
			}
		}
	}
}

func TestDefaultMigrationOptionsKeepTheProgressTimeout(t *testing.T) {
	if got := DefaultMigrationOptions().ProgressTimeoutMs; got != 60_000 {
		t.Fatalf("default progress timeout = %d ms, want 60000", got)
	}
}
