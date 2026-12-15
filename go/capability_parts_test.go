package net

// Capability parts, slice 6
// (docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md):
// the typed announce refusal (NET_ERR_CAPABILITY_REFUSED, -138, in place of
// the catch-all NET_ERR_CAPABILITY for a refused set), the
// MeshConfig.CapabilityParts knob, and capability snapshots carrying the
// Complete flag.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestCapabilityRefusedHeaderParity(t *testing.T) {
	if got := netErrCapabilityRefused; got != -138 {
		t.Fatalf(
			"NET_ERR_CAPABILITY_REFUSED = %d in go/net.h, want -138 — the C ABI, "+
				"the Rust ffi::mesh constant and every binding must agree on this number",
			got,
		)
	}
	err := capabilityErrorFromCode(netErrCapabilityRefused)
	if !errors.Is(err, ErrCapabilityRefused) || errors.Is(err, ErrCapability) {
		t.Fatalf("capabilityErrorFromCode(%d) = %v, want ErrCapabilityRefused alone",
			netErrCapabilityRefused, err)
	}
}

// The shared fixture names every refusal kind the core classifies; each
// reaches Go as the one code above. Read here so a fixture the Go suite
// cannot parse fails it.
func TestCapabilityRefusalFixtureIsReadable(t *testing.T) {
	requireCrateTree(t)
	raw, err := os.ReadFile("../net/crates/net/tests/cross_lang_capability/announce_refusal_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx struct {
		Prefix  string `json:"prefix"`
		Vectors []struct {
			Kind string `json:"kind"`
			Wire string `json:"wire"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	if len(fx.Vectors) == 0 {
		t.Fatal("no vectors")
	}
	for _, v := range fx.Vectors {
		if !strings.HasPrefix(v.Wire, fx.Prefix+v.Kind+": ") {
			t.Errorf("vector %q: wire %q does not carry its kind", v.Kind, v.Wire)
		}
	}
}

func newCapsMesh(t *testing.T, parts bool) *MeshNode {
	t.Helper()
	m, err := NewMeshNode(MeshConfig{
		BindAddr:        reserveLocalUDPPort(t),
		PskHex:          meshPsk,
		CapabilityParts: &parts,
	})
	if err != nil {
		t.Fatalf("new mesh: %v", err)
	}
	return m
}

func TestAnnounceRefusalIsTypedAndCapabilityPartsReachesTheConfig(t *testing.T) {
	tooMany := make([]string, 8193)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("t%d", i)
	}
	wide := make([]string, 300)
	for i := range wide {
		wide[i] = fmt.Sprintf("user-tag-%04d-%s", i, strings.Repeat("x", 24))
	}

	off := newCapsMesh(t, false)
	defer off.Shutdown()
	if err := off.AnnounceCapabilities(CapabilitySet{Tags: tooMany}); !errors.Is(err, ErrCapabilityRefused) {
		t.Fatalf("over the tag cap: got %v, want ErrCapabilityRefused", err)
	}
	if err := off.AnnounceCapabilities(CapabilitySet{Tags: wide}); !errors.Is(err, ErrCapabilityRefused) {
		t.Fatalf("over one packet with parts off: got %v, want ErrCapabilityRefused", err)
	}

	on := newCapsMesh(t, true)
	defer on.Shutdown()
	if err := on.AnnounceCapabilities(CapabilitySet{Tags: wide}); err != nil {
		t.Fatalf("with CapabilityParts the same set goes out as parts: %v", err)
	}
}

func TestCapabilitySnapshotsCarryComplete(t *testing.T) {
	m := newCapsMesh(t, false)
	defer m.Shutdown()
	if err := m.AnnounceCapabilities(CapabilitySet{Tags: []string{"role-a"}}); err != nil {
		t.Fatalf("announce: %v", err)
	}
	snap, err := m.CapabilitiesOf(m.NodeID())
	if err != nil {
		t.Fatalf("capabilities_of: %v", err)
	}
	if snap == nil || snap.NodeID != m.NodeID() || !snap.Complete {
		t.Fatalf("own snapshot: %+v", snap)
	}
	found := false
	for _, tag := range snap.Tags {
		found = found || tag == "role-a"
	}
	if !found {
		t.Fatalf("own snapshot lacks its tag: %+v", snap)
	}
	unknown, err := m.CapabilitiesOf(m.NodeID() ^ 0xDEAD)
	if err != nil || unknown != nil {
		t.Fatalf("an unknown node: (%+v, %v), want (nil, nil)", unknown, err)
	}
	snaps, err := m.FindCapabilities(CapabilityFilter{RequireTags: []string{"role-a"}})
	if err != nil {
		t.Fatalf("find_capabilities: %v", err)
	}
	if len(snaps) != 1 || snaps[0].NodeID != m.NodeID() || !snaps[0].Complete {
		t.Fatalf("find_capabilities: %+v", snaps)
	}
}
