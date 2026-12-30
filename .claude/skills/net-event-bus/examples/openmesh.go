// Two programs that know nothing of each other meet on an open mesh.
//
// An open mesh is one that anybody may join with its public descriptor.
// JoinOpenMesh is the whole of it: the program gets an identity there, which it
// keeps, and a hub that carries it to everybody else. Nobody exchanges keys or
// addresses, and no hub operator is asked.
//
// The other side of that: whoever is on the mesh can call what you serve.
//
// NET_OPEN_MESH names the mesh, as "<descriptor file or text>#<root key>". For
// one of your own on this machine, from a checkout of Net:
//
//	cargo run -p net-mesh-sdk --example open_mesh_hub
//
// Expected final line: RESULT ok mesh=street path=relayed
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	mesh "github.com/ai-2070/net/go"
)

func join(app, state string) (*mesh.MeshNode, *mesh.MeshRpc) {
	node, err := mesh.JoinOpenMesh(mesh.OpenJoin{
		Mesh: os.Getenv("NET_OPEN_MESH"),
		App:  app,
		// Only so that the example leaves nothing behind. Without StateDir the
		// identity is kept beside the CLI's state, and the next run has it
		// again.
		StateDir: filepath.Join(state, app),
	})
	if err != nil {
		log.Fatalf("join as %s: %v", app, err)
	}
	rpc, err := mesh.NewMeshRpc(node)
	if err != nil {
		log.Fatalf("rpc of %s: %v", app, err)
	}
	return node, rpc
}

func main() {
	state, err := os.MkdirTemp("", "openmesh-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(state)

	greeter, server := join("greeter", state)
	defer greeter.Shutdown()
	defer server.Close()
	serving, err := mesh.TypedServe[string, string](mesh.NewTypedMeshRpc(server), "greet",
		func(who string) (string, error) { return "hello " + who, nil })
	if err != nil {
		log.Fatalf("serve: %v", err)
	}
	defer serving.Close()

	// Usually another machine.
	caller, client := join("caller", state)
	defer caller.Shutdown()
	defer client.Close()
	var providers []uint64
	for deadline := time.Now().Add(20 * time.Second); len(providers) == 0; {
		if time.Now().After(deadline) {
			log.Fatal("nobody serves `greet`")
		}
		time.Sleep(100 * time.Millisecond)
		if providers, err = client.FindServiceNodes("greet"); err != nil {
			log.Fatalf("find: %v", err)
		}
	}

	// Both are attached to the hub and not to each other. This opens a session
	// between them, encrypted end to end; the hub only carries it.
	path, err := caller.EnsureSession(providers[0], 10*time.Second)
	if err != nil {
		log.Fatalf("session: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reply, err := mesh.TypedCall[string, string](
		ctx, mesh.NewTypedMeshRpc(client), providers[0], "greet", "stranger")
	if err != nil {
		log.Fatalf("call: %v", err)
	}
	fmt.Println(reply)
	status, _ := caller.OpenMeshStatus()
	fmt.Printf("RESULT ok mesh=%s path=%s\n", status.Mesh, path)
}
