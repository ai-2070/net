package net

// Pins the keep-attached functions in the header cgo compiles and in the one
// the crate ships, and what they and MeshConfig.PeerStore do.

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestKeepAttachedPrototypes(t *testing.T) {
	want := map[string]string{
		"net_mesh_keep_attached": "net_meshnode_t* handle, uint64_t peer_node_id",
		"net_mesh_keep_attached_via": "net_meshnode_t* handle, uint64_t peer_node_id, " +
			"const char* via, const char* peer_pubkey_hex",
		"net_mesh_release_attached": "net_meshnode_t* handle, uint64_t peer_node_id",
		"net_mesh_attached_peers": "net_meshnode_t* handle, uint64_t* out_ids, " +
			"size_t capacity, size_t* out_count",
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

func attached(t *testing.T, node *MeshNode, want ...uint64) {
	t.Helper()
	got, err := node.AttachedPeers()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("attached: %v, want %v", got, want)
	}
}

func TestKeepAttached(t *testing.T) {
	a, b, cleanup := meshHandshakePair(t)
	defer cleanup()
	attached(t, a)
	if kept, err := a.KeepAttached(7); kept || err != nil {
		t.Fatalf("a peer never dialed: %v, %v", kept, err)
	}
	if kept, err := a.KeepAttached(b.NodeID()); !kept || err != nil {
		t.Fatalf("a peer dialed before: %v, %v", kept, err)
	}
	attached(t, a, b.NodeID())
	for _, want := range []bool{true, false} {
		if released, err := a.ReleaseAttached(b.NodeID()); released != want || err != nil {
			t.Fatalf("release: %v, %v, want %v", released, err, want)
		}
	}
	attached(t, a)

	key, err := b.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	// More than the 16 that AttachedPeers makes room for at first.
	var ids []uint64
	for id := uint64(1); id <= 40; id++ {
		if err := a.KeepAttachedVia(id, "127.0.0.1:9", key); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	attached(t, a, ids...)
	for _, bad := range [][2]string{{"nowhere", key}, {"127.0.0.1:9", "abc"}} {
		if err := a.KeepAttachedVia(99, bad[0], bad[1]); err == nil {
			t.Fatalf("%v was accepted", bad)
		}
	}
	attached(t, a, ids...)
}

// A node started on the file of an earlier one keeps that one's peers.
func TestPeerStoreSurvivesARestart(t *testing.T) {
	store := filepath.Join(t.TempDir(), "peers")
	aAddr, bAddr := allocPortPair(t)
	cfg := MeshConfig{BindAddr: aAddr, PskHex: meshPsk, PeerStore: store}
	b, err := NewMeshNode(MeshConfig{BindAddr: bAddr, PskHex: meshPsk})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Shutdown()
	a, err := NewMeshNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	key, err := b.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan error, 1)
	id := a.NodeID()
	go func() {
		_, err := b.Accept(id)
		accepted <- err
	}()
	err = a.Connect(bAddr, key, b.NodeID())
	if err == nil {
		err = <-accepted
	}
	if err != nil {
		a.Shutdown()
		t.Fatal(err)
	}
	attached(t, a, b.NodeID())
	if err := a.Shutdown(); err != nil {
		t.Fatal(err)
	}

	// The old socket may take a moment to go, and the address does not matter.
	cfg.BindAddr = "127.0.0.1:0"
	again, err := NewMeshNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Shutdown()
	attached(t, again, b.NodeID())
}
