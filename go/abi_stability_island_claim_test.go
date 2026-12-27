package net

// Pins the exclusive-claim functions in the header cgo compiles and in the one
// the crate ships, and the two error codes.

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestIslandClaimPrototypes(t *testing.T) {
	want := map[string]string{
		"net_mesh_claim_island_exclusive": "net_meshnode_t* handle, const char* criteria_json, " +
			"int* out_found, net_island_claim_t** out_claim",
		"net_island_claim_island":        "net_island_claim_t* claim",
		"net_island_claim_fencing_token": "net_island_claim_t* claim",
		"net_island_claim_check":         "net_island_claim_t* claim, int* out_reason",
		"net_island_claim_wait_lost":     "net_island_claim_t* claim, uint32_t timeout_ms, int* out_reason",
		"net_island_claim_release":       "net_island_claim_t* claim",
		"net_island_claim_free":          "net_island_claim_t* claim",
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

func TestIslandClaimCodes(t *testing.T) {
	h := parseHeader(t, "net.h")
	for name, want := range map[string]string{
		"NET_ERR_ISLAND_CLAIM_LOST":     "-141",
		"NET_ERR_ISLAND_TOO_FEW_VOTERS": "-142",
	} {
		if got := h.consts[name]; got != want {
			t.Errorf("%s is %q in go/net.h, want %s", name, got, want)
		}
	}
}
