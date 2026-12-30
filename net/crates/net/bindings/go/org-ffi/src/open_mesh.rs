//! Join an open mesh, and prove this node's identity to a peer.

use std::ffi::{c_char, c_int, CStr};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use net::adapter::net::{MeshNode, SessionPath};
use net::ffi::mesh::MeshNodeHandle;
use net_sdk::enrollment::local::{LocalMeshError, OpenJoin, OpenMeshLink};
use net_sdk::Mesh;

use crate::{block_on, write_err, NET_ORG_ERR_NULL, NET_ORG_ERR_PROVISION, NET_ORG_OK};

/// Keeps a node on its open mesh; see [`net_org_join_open_mesh`].
pub struct NetOrgOpenMesh {
    link: OpenMeshLink,
}

/// The text of `s`; `Ok(None)` for NULL.
///
/// # Safety
/// `s` is NULL or a NUL-terminated string.
unsafe fn optional(s: *const c_char) -> Result<Option<String>, String> {
    if s.is_null() {
        return Ok(None);
    }
    // SAFETY: not NULL, and NUL-terminated by the caller's contract.
    let text = unsafe { CStr::from_ptr(s) }.to_str();
    let text = text.map_err(|_| "an argument is not UTF-8".to_string())?;
    Ok(Some(text.to_string()).filter(|t| !t.is_empty()))
}

/// Put this program on an open mesh: find or make its identity there, start
/// its node and attach it to a hub.
///
/// `mesh` is the name of a mesh joined on this machine (by the CLI too), or
/// `<descriptor file or text>#<root key>`. `app` names the program there; the
/// identity is kept under that name. The rest may be NULL or 0: `profile`
/// (`default`), `state_dir` (beside the CLI's state), `bind_addr` (any free
/// port) and `wait_ms`, how long the hubs have to answer (20 seconds).
///
/// On success `*out_node` is a started node, freed with `net_mesh_free`, and
/// `*out_open_mesh` is what keeps it on the mesh: free that after the node is
/// shut down, with [`net_org_open_mesh_free`]. Failure returns
/// `NET_ORG_ERR_PROVISION` with a plain message on `*out_err`.
#[unsafe(no_mangle)]
pub extern "C" fn net_org_join_open_mesh(
    mesh: *const c_char,
    app: *const c_char,
    profile: *const c_char,
    state_dir: *const c_char,
    bind_addr: *const c_char,
    wait_ms: u64,
    out_node: *mut *mut MeshNodeHandle,
    out_open_mesh: *mut *mut NetOrgOpenMesh,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_ORG_ERR_NULL, {
        if mesh.is_null() || app.is_null() || out_node.is_null() || out_open_mesh.is_null() {
            return NET_ORG_ERR_NULL;
        }
        let asked = || -> Result<OpenJoin, String> {
            // SAFETY: each is NULL or a C string, by this function's contract.
            let text = |s| unsafe { optional(s) };
            let (mesh, app) = (text(mesh)?.unwrap_or_default(), text(app)?);
            let mut join = OpenJoin::new(&mesh, &app.unwrap_or_default());
            if let Some(profile) = text(profile)? {
                join.profile = profile;
            }
            join.state_dir = text(state_dir)?.map(Into::into);
            if let Some(bind) = text(bind_addr)? {
                let bind = bind.parse().map_err(|e| format!("bind address: {e}"))?;
                join.bind = Some(bind);
            }
            if wait_ms != 0 {
                join.wait = Duration::from_millis(wait_ms);
            }
            Ok(join)
        };
        let joined = asked().and_then(|join| {
            block_on(Mesh::join_open(join)).map_err(|e: LocalMeshError| e.to_string())
        });
        match joined {
            Ok(joined) => {
                let (node, configs) = (joined.mesh.node_arc(), joined.mesh.channel_configs_arc());
                let open_mesh = Box::new(NetOrgOpenMesh { link: joined.link });
                // SAFETY: neither is NULL, and both are writable by contract.
                unsafe {
                    out_node.write(Box::into_raw(Box::new(MeshNodeHandle::new(node, configs))));
                }
                // SAFETY: as above.
                unsafe {
                    out_open_mesh.write(Box::into_raw(open_mesh));
                }
                NET_ORG_OK
            }
            Err(e) => {
                write_err(out_err, format!("open mesh: {e}"));
                NET_ORG_ERR_PROVISION
            }
        }
    })
}

/// How the node stands on its open mesh. Returns 1 while it is attached to a
/// hub, with the hub's node id in `*out_hub`; 0 while it is not, with the
/// reason in `*out_err` when there is one; or a negative code. The name of the
/// mesh goes to `*out_name`. Free both strings with `net_org_free_cstring`.
/// Each output may be NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_org_open_mesh_status(
    open_mesh: *const NetOrgOpenMesh,
    out_name: *mut *mut c_char,
    out_hub: *mut u64,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_ORG_ERR_NULL, {
        if open_mesh.is_null() {
            return NET_ORG_ERR_NULL;
        }
        // SAFETY: a live handle from `net_org_join_open_mesh`.
        let link = unsafe { &(*open_mesh).link };
        write_err(out_name, link.descriptor().name().to_string());
        let state = link.state();
        match state.hub {
            Some(hub) => {
                if !out_hub.is_null() {
                    // SAFETY: not NULL, and writable by contract.
                    unsafe { out_hub.write(hub.node_id) };
                }
                1
            }
            None => {
                if let Some(e) = state.error {
                    write_err(out_err, e);
                }
                0
            }
        }
    })
}

/// Stop keeping the node on its open mesh, and let another process use its
/// identity. NULLs `*open_mesh`. Idempotent on NULL or a pointer to NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_org_open_mesh_free(open_mesh: *mut *mut NetOrgOpenMesh) {
    ffi_guard!((), {
        if open_mesh.is_null() {
            return;
        }
        // SAFETY: not NULL, and points to a handle or NULL by contract.
        let held = unsafe { open_mesh.replace(std::ptr::null_mut()) };
        if !held.is_null() {
            // SAFETY: made by `Box::into_raw`, and taken out of the slot above.
            drop(unsafe { Box::from_raw(held) });
        }
    })
}

/// Make sure there is a session with `node_id` before talking to it: a node
/// learned of through a hub is reachable even though none was ever opened.
/// Tries it directly, then through the hub, within `timeout_ms`. Returns 1 for
/// a session that was there, 2 for a direct one, 3 for one through the hub, or
/// `NET_ORG_ERR_PROVISION` with a plain message. The node has to have announced
/// its Noise key, as every node on an open mesh does. `mesh_arc` is
/// **consumed** (a fresh clone per call; Go must NOT free it).
#[unsafe(no_mangle)]
pub extern "C" fn net_org_ensure_session(
    mesh_arc: *mut Arc<MeshNode>,
    node_id: u64,
    timeout_ms: u64,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_ORG_ERR_NULL, {
        if mesh_arc.is_null() {
            return NET_ORG_ERR_NULL;
        }
        // SAFETY: `mesh_arc` is a boxed clone that the caller hands over.
        let node: Arc<MeshNode> = unsafe { *Box::from_raw(mesh_arc) };
        match block_on(node.ensure_session(node_id, Duration::from_millis(timeout_ms))) {
            Ok(SessionPath::Existing) => 1,
            Ok(SessionPath::Direct) => 2,
            Ok(SessionPath::Relayed) => 3,
            Err(e) => {
                write_err(out_err, format!("ensure session: {e}"));
                NET_ORG_ERR_PROVISION
            }
        }
    })
}

/// Prove to `peer_node_id`, on the current session, that this node holds its
/// identity's key. A provider that lets in only the callers it lists needs it
/// before a direct call; a new session needs it again. Failure returns
/// `NET_ORG_ERR_PROVISION` with a plain message. `mesh_arc` is **consumed** (a
/// fresh clone per call; Go must NOT free it).
#[unsafe(no_mangle)]
pub extern "C" fn net_org_prove_identity(
    mesh_arc: *mut Arc<MeshNode>,
    peer_node_id: u64,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_ORG_ERR_NULL, {
        if mesh_arc.is_null() {
            return NET_ORG_ERR_NULL;
        }
        // SAFETY: `mesh_arc` is a boxed clone that the caller hands over.
        let node: Arc<MeshNode> = unsafe { *Box::from_raw(mesh_arc) };
        match block_on(node.prove_identity_to(peer_node_id)) {
            Ok(()) => NET_ORG_OK,
            Err(e) => {
                write_err(out_err, format!("prove identity: {e}"));
                NET_ORG_ERR_PROVISION
            }
        }
    })
}
