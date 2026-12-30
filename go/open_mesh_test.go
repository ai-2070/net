package net

// Joining an open mesh with one call: a hub from the Rust SDK's open_mesh_hub
// example, and two programs on it that know nothing of each other.

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// startOpenMesh runs a hub until the test ends, and returns what names its mesh.
func startOpenMesh(t *testing.T) string {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	crate := filepath.Join(filepath.Dir(thisFile), "..", "net", "crates", "net")
	if _, err := os.Stat(crate); err != nil {
		t.Skipf("crate root not present (%v) — standalone checkout", err)
	}
	if _, err := exec.LookPath("cargo"); err != nil {
		t.Skip("no Rust toolchain to run a hub with")
	}
	hub := exec.Command("cargo", "run", "-q", "-p", "net-mesh-sdk",
		"--features", "net,cortex,fixtures", "--example", "open_mesh_hub")
	hub.Dir, hub.Stderr = crate, os.Stderr
	stdin, err := hub.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := hub.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := hub.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = hub.Wait()
	})
	mesh, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		t.Fatalf("the hub did not start: %v", err)
	}
	return strings.TrimSpace(mesh)
}

func TestJoinOpenMesh(t *testing.T) {
	street, dir := startOpenMesh(t), t.TempDir()
	join := func(app string) (*MeshNode, error) {
		return JoinOpenMesh(OpenJoin{Mesh: street, App: app, StateDir: filepath.Join(dir, app)})
	}
	greeter, err := join("greeter")
	if err != nil {
		t.Fatal(err)
	}
	defer greeter.Shutdown()
	caller, err := join("caller")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { caller.Shutdown() }()
	status, ok := caller.OpenMeshStatus()
	if !ok || status.Mesh != "street" || status.Hub == 0 || status.Err != "" {
		t.Fatalf("status: %+v, %v", status, ok)
	}

	serverRaw, err := NewMeshRpc(greeter)
	if err != nil {
		t.Fatal(err)
	}
	defer serverRaw.Close()
	clientRaw, err := NewMeshRpc(caller)
	if err != nil {
		t.Fatal(err)
	}
	defer clientRaw.Close()
	served, err := TypedServe[string, string](NewTypedMeshRpc(serverRaw), "greet",
		func(who string) (string, error) { return "hello " + who, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer served.Close()
	deadline := time.Now().Add(20 * time.Second)
	for {
		nodes, err := clientRaw.FindServiceNodes("greet")
		if err == nil && slices.Contains(nodes, greeter.NodeID()) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the caller never heard of it: %v, %v", nodes, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Nobody introduced them; the hub carries the session.
	path, err := caller.EnsureSession(greeter.NodeID(), 10*time.Second)
	if err != nil || path != SessionRelayed {
		t.Fatalf("EnsureSession: %q, %v", path, err)
	}
	if err := caller.ProveIdentityTo(greeter.NodeID()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	said, err := TypedCall[string, string](ctx, NewTypedMeshRpc(clientRaw), greeter.NodeID(), "greet", "stranger")
	if err != nil || said != "hello stranger" {
		t.Fatalf("greet: %q, %v", said, err)
	}

	// One identity, one running program.
	if _, err := join("caller"); err == nil || !strings.Contains(err.Error(), "in use by another process") {
		t.Fatalf("a second caller: %v", err)
	}
	was := caller.NodeID()
	clientRaw.Close()
	if err := caller.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if _, ok := caller.OpenMeshStatus(); ok {
		t.Fatal("a status after Shutdown")
	}
	again, err := join("caller")
	if err != nil {
		t.Fatal(err)
	}
	caller = again
	if caller.NodeID() != was {
		t.Fatal("another identity the second time")
	}
}

func TestOpenMeshABI(t *testing.T) {
	if orgABIVersion < 0x0005 {
		t.Fatalf("orgABIVersion = 0x%04x, want 0x0005 or later", orgABIVersion)
	}
	for want, join := range map[string]OpenJoin{
		"root key":        {Mesh: "./street.mesh", App: "app"},
		"1-64 characters": {Mesh: "street", App: "a/b"},
		"bind address":    {Mesh: "street", App: "app", BindAddr: "nowhere"},
	} {
		join.StateDir = t.TempDir()
		if _, err := JoinOpenMesh(join); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("JoinOpenMesh(%+v): %v, want %q", join, err, want)
		}
	}
	node := newMeshForCaps(t)
	defer node.Shutdown()
	if _, ok := node.OpenMeshStatus(); ok {
		t.Error("a status for a node that is on no open mesh")
	}
	if _, err := node.EnsureSession(7, time.Second); err == nil {
		t.Error("EnsureSession reached a node nobody announced")
	}
	if err := node.ProveIdentityTo(7); err == nil {
		t.Error("ProveIdentityTo proved to nobody")
	}
}
