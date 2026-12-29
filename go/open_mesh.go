package net

// Open meshes: joining one with a public descriptor, and reaching the nodes
// behind its hubs.

/*
#include <stdint.h>
#include <stdlib.h>
#include "net.h"

typedef struct net_org_open_mesh_s net_org_open_mesh_t;

extern int  net_org_join_open_mesh(const char* mesh, const char* app,
    const char* profile, const char* state_dir, const char* bind_addr,
    uint64_t wait_ms, net_meshnode_t** out_node,
    net_org_open_mesh_t** out_open_mesh, char** out_err);
extern int  net_org_open_mesh_status(const net_org_open_mesh_t* open_mesh,
    char** out_name, uint64_t* out_hub, char** out_err);
extern void net_org_open_mesh_free(net_org_open_mesh_t** open_mesh);
extern int  net_org_ensure_session(void* mesh_arc, uint64_t node_id,
    uint64_t timeout_ms, char** out_err);
extern int  net_org_prove_identity(void* mesh_arc, uint64_t peer_node_id,
    char** out_err);
*/
import "C"

import (
	"errors"
	"fmt"
	"runtime"
	"time"
	"unsafe"
)

// OpenJoin says how JoinOpenMesh joins an open mesh. Mesh and App are needed.
type OpenJoin struct {
	// Mesh is the name of a mesh joined on this machine (by the CLI too), or
	// "<descriptor file or text>#<root key>".
	Mesh string
	// App names this program on the mesh, in 1-64 characters of
	// [A-Za-z0-9._-]. Its identity is kept under this name and used the next
	// time.
	App string
	// Profile is the CLI's --profile. Empty means "default".
	Profile string
	// StateDir is where to keep the identity instead of beside the CLI's state.
	StateDir string
	// BindAddr is the local bind address. Empty means any free port.
	BindAddr string
	// Wait is how long the hubs have to answer. Zero means 20 seconds.
	Wait time.Duration
}

// OpenMeshStatus is how a node of JoinOpenMesh stands on its mesh.
type OpenMeshStatus struct {
	// Mesh is the name of the mesh.
	Mesh string
	// Hub is the node id of the hub it is attached to; 0 while there is none.
	Hub uint64
	// Err says why the last attempt to attach failed.
	Err string
}

// SessionPath is how EnsureSession found or made a session.
type SessionPath string

const (
	// SessionExisting is a session that was already there.
	SessionExisting SessionPath = "existing"
	// SessionDirect goes to an address that the node announced.
	SessionDirect SessionPath = "direct"
	// SessionRelayed goes through the hub.
	SessionRelayed SessionPath = "relayed"
)

// openMeshLink is guarded by its node's mu.
type openMeshLink struct {
	ptr *C.net_org_open_mesh_t
}

func (l *openMeshLink) free() {
	if l != nil {
		C.net_org_open_mesh_free(&l.ptr)
	}
}

// JoinOpenMesh puts this program on an open mesh: it finds or makes its
// identity there, starts its node and attaches it to a hub. It fails when no
// hub answers. Call Shutdown when done.
//
// The mesh key is public, so anyone may be on the other end: whatever the node
// serves, strangers can call.
func JoinOpenMesh(join OpenJoin) (*MeshNode, error) {
	args := [5]*C.char{}
	for i, arg := range []string{join.Mesh, join.App, join.Profile, join.StateDir, join.BindAddr} {
		args[i] = C.CString(arg)
		defer C.free(unsafe.Pointer(args[i]))
	}
	var node *C.net_meshnode_t
	link := &openMeshLink{}
	var errPtr *C.char
	code := C.net_org_join_open_mesh(args[0], args[1], args[2], args[3], args[4],
		C.uint64_t(join.Wait.Milliseconds()), &node, &link.ptr, &errPtr)
	if err := openMeshError(code, errPtr); err != nil {
		return nil, err
	}
	m := &MeshNode{handle: node, openMesh: link}
	runtime.SetFinalizer(m, (*MeshNode).free)
	return m, nil
}

// OpenMeshStatus says how a node of JoinOpenMesh stands on its mesh, and false
// for any other node, or one that is shut down.
func (m *MeshNode) OpenMeshStatus() (OpenMeshStatus, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil || m.openMesh == nil {
		return OpenMeshStatus{}, false
	}
	var name, errPtr *C.char
	var hub C.uint64_t
	if C.net_org_open_mesh_status(m.openMesh.ptr, &name, &hub, &errPtr) < 0 {
		return OpenMeshStatus{}, false
	}
	return OpenMeshStatus{Mesh: readOrgCError(name), Hub: uint64(hub), Err: readOrgCError(errPtr)}, true
}

// EnsureSession makes sure there is a session with nodeID before talking to it:
// a node learned of through a hub is reachable even though none was ever
// opened. It tries the node directly, then through the hub, within timeout. The
// node has to have announced its Noise key, as every node on an open mesh does.
func (m *MeshNode) EnsureSession(nodeID uint64, timeout time.Duration) (SessionPath, error) {
	arc := m.arcClonePtr()
	if arc == nil {
		return "", ErrShuttingDown
	}
	var errPtr *C.char
	code := C.net_org_ensure_session(arc, C.uint64_t(nodeID), C.uint64_t(timeout.Milliseconds()), &errPtr)
	switch code {
	case 1:
		return SessionExisting, nil
	case 2:
		return SessionDirect, nil
	case 3:
		return SessionRelayed, nil
	}
	return "", openMeshError(code, errPtr)
}

// ProveIdentityTo proves to the peer, on the current session, that this node
// holds its identity's key. A provider that lets in only the callers it lists
// needs it before a direct call; a new session needs it again.
func (m *MeshNode) ProveIdentityTo(peerNodeID uint64) error {
	arc := m.arcClonePtr()
	if arc == nil {
		return ErrShuttingDown
	}
	var errPtr *C.char
	return openMeshError(C.net_org_prove_identity(arc, C.uint64_t(peerNodeID), &errPtr), errPtr)
}

func openMeshError(code C.int, errPtr *C.char) error {
	why := readOrgCError(errPtr)
	if code == 0 {
		return nil
	}
	if why == "" {
		why = fmt.Sprintf("net: open mesh call failed (code %d)", int(code))
	}
	return errors.New(why)
}
