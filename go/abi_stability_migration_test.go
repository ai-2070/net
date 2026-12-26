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

// Go implements these, so a change of one breaks it at run time and not when
// it is built.
func TestChunkDispatcherPrototypes(t *testing.T) {
	want := []string{
		"typedef int (*net_compute_snapshot_chunk_fn)( uint64_t daemon_id, uint64_t offset, " +
			"uint8_t** out_ptr, size_t* out_len);",
		"typedef int (*net_compute_restore_chunk_fn)( uint64_t daemon_id, " +
			"const uint8_t* chunk_ptr, size_t chunk_len, uint64_t offset, uint64_t total);",
		"int net_compute_set_chunk_dispatcher( net_compute_snapshot_chunk_fn snapshot_chunk, " +
			"net_compute_restore_chunk_fn restore_chunk);",
		"int net_compute_runtime_set_migration_limits( net_compute_runtime_t* handle, " +
			"uint64_t max_snapshot_bytes, uint64_t max_inflight_bytes, uint64_t max_log_bytes, " +
			"const char* chunk_dir, size_t chunk_dir_len, char** err_out);",
		"#define NET_COMPUTE_CHUNKS_UNSUPPORTED 1",
		"char* net_compute_frozen_daemons_json( net_compute_runtime_t* runtime);",
		"int net_compute_bring_back( net_compute_runtime_t* runtime, uint64_t origin_hash, " +
			"uint8_t* out_goes_on, char** err_out);",
	}
	shipped := filepath.Join("..", "net", "crates", "net", "include", "net.go.h")
	for _, path := range []string{"net.h", shipped} {
		header, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		flat := strings.Join(strings.Fields(string(header)), " ")
		for _, declaration := range want {
			if !strings.Contains(flat, declaration) {
				t.Errorf("%s does not have\n  %s", path, declaration)
			}
		}
	}
}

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
