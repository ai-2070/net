//! PyO3 surface for device enrollment (`HERMES_INTEGRATION_PLAN_V2.md`
//! Phase 1).
//!
//! Thin wrappers over `net_sdk::enrollment` / `net_sdk::operator` /
//! `net_sdk::devices`: the invite → join → approve handshake and the
//! operator-side device-lifecycle facade, exposed so a Python operator can
//! mint invites, approve requests, and manage devices, and a Python device can
//! build a signed [`PyJoinRequest`] and verify the [`PyJoinOutcome`] it gets
//! back.
//!
//! **H8 (no key material, ever).** [`PyJoinRequest::create`] and
//! [`PyOperatorEnrollment`] take opaque `Identity` handles; the private ed25519
//! seed is read inside Rust (via `to_sdk`) and never surfaces to Python.
//! Everything crossing the boundary is a *public* entity-id, an invite string,
//! or signed chain bytes. The one implementation of the handshake lives in the
//! Rust SDK (bridge doctrine H2) — this file forwards.
//!
//! **Scope.** This is the transport-independent surface. The *live* device
//! `join` and operator `serve_enrollment` (which drive the mesh nRPC wire) are
//! a follow-up on the SDK `Mesh` handle.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::runtime::Runtime;

use net::adapter::net::channel::ChannelConfigRegistry;
use net::adapter::net::identity::TokenCache;
use net::adapter::net::MeshNode;
use net_sdk::delegation::DEFAULT_DELEGATION_DEPTH;
use net_sdk::devices::DeviceRecord;
use net_sdk::enrollment::{
    fingerprint as sdk_fingerprint, DeviceEnrollment, InviteToken, JoinOutcome, JoinRequest,
};
use net_sdk::mesh::Mesh;
use net_sdk::mesh_rpc::ServeHandle;
use net_sdk::operator::OperatorEnrollment;
use net_sdk::Identity as SdkIdentity;

use crate::async_bridge::CoroFailure;
use crate::delegation::{entity_id_from_bytes, to_sdk, PyDelegationChain, PyRevocationRegistry};
use crate::identity::Identity;

// Joining a mesh through a hub's relay is SDK code, so `nat-traversal` has to
// reach the SDK too. This does not compile when it stays behind.
#[cfg(feature = "nat-traversal")]
const _: () = {
    let _ = net_sdk::mesh::Mesh::nat_type;
};

/// Rebuild a Python `Identity` handle from an SDK identity — the keypair `Arc`
/// is shared; a fresh token cache is attached. The private seed stays in Rust.
fn to_py_identity(sdk: &SdkIdentity) -> Identity {
    Identity {
        keypair: sdk.keypair().clone(),
        cache: Arc::new(TokenCache::new()),
        generation: sdk.issuer_generation(),
    }
}

fn enroll_err(msg: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(msg.to_string())
}

/// A short, human-comparable fingerprint of an entity-id (the 32-byte ed25519
/// public key), shown on both sides of a join so a human can confirm the mesh
/// identity matches — `A1B2-C3D4-E5F6-0789`.
#[pyfunction]
pub fn fingerprint(entity: &[u8]) -> PyResult<String> {
    Ok(sdk_fingerprint(&entity_id_from_bytes(entity)?))
}

/// A pre-authorization to *ask* to join a mesh — not a key. Carries the mesh
/// `root`, a `rendezvous` locator, a single-use nonce, and a short TTL.
#[pyclass(name = "InviteToken")]
#[derive(Clone)]
pub struct PyInviteToken {
    pub(crate) inner: InviteToken,
}

#[pymethods]
impl PyInviteToken {
    /// Parse an invite string (`net-invite:<base64url>`). Raises on a missing
    /// prefix, bad base64, or malformed bytes.
    #[staticmethod]
    fn decode(s: &str) -> PyResult<Self> {
        Ok(Self {
            inner: InviteToken::decode(s).map_err(enroll_err)?,
        })
    }

    /// The copy-paste / QR invite string.
    fn encode(&self) -> String {
        self.inner.encode()
    }

    /// The mesh root entity-id this invite admits into (32 bytes).
    #[getter]
    fn root<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.root.as_bytes())
    }

    /// The rendezvous locator the device dials (opaque transport string).
    #[getter]
    fn rendezvous(&self) -> String {
        self.inner.rendezvous.clone()
    }

    /// Unix-seconds expiry.
    #[getter]
    fn expires_at(&self) -> u64 {
        self.inner.expires_at
    }

    /// The displayed fingerprint of the mesh root — show it to the joiner.
    fn root_fingerprint(&self) -> String {
        self.inner.root_fingerprint()
    }

    /// Whether the invite has expired at `now` (unix secs).
    fn is_expired(&self, now: u64) -> bool {
        self.inner.is_expired(now)
    }

    /// Canonical wire bytes.
    fn to_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.to_bytes())
    }

    /// Parse canonical wire bytes.
    #[staticmethod]
    fn from_bytes(data: &[u8]) -> PyResult<Self> {
        Ok(Self {
            inner: InviteToken::from_bytes(data).map_err(enroll_err)?,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "InviteToken(root_fingerprint={}, rendezvous={:?}, expires_at={})",
            self.inner.root_fingerprint(),
            self.inner.rendezvous,
            self.inner.expires_at
        )
    }
}

/// A device's request to join, signed by the device's own key.
#[pyclass(name = "JoinRequest")]
#[derive(Clone)]
pub struct PyJoinRequest {
    pub(crate) inner: JoinRequest,
}

#[pymethods]
impl PyJoinRequest {
    /// Build + sign a request against `invite`. `device` is the opaque
    /// `Identity` handle whose key is being enrolled (H8: seed stays in Rust).
    #[staticmethod]
    fn create(device: &Identity, name: &str, tags: Vec<String>, invite: &PyInviteToken) -> Self {
        Self {
            inner: JoinRequest::create(&to_sdk(device), name, tags, &invite.inner),
        }
    }

    /// `True` if the device's self-signature verifies (it holds its key).
    fn verify_self_signature(&self) -> bool {
        self.inner.verify_self_signature().is_ok()
    }

    /// The device entity-id (32 bytes).
    #[getter]
    fn device<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.device.as_bytes())
    }

    /// The device-chosen name.
    #[getter]
    fn name(&self) -> String {
        self.inner.name.clone()
    }

    /// The device-chosen tags.
    #[getter]
    fn tags(&self) -> Vec<String> {
        self.inner.tags.clone()
    }

    /// Canonical wire bytes.
    fn to_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.to_bytes())
    }

    /// Parse canonical wire bytes (does not verify the signature).
    #[staticmethod]
    fn from_bytes(data: &[u8]) -> PyResult<Self> {
        Ok(Self {
            inner: JoinRequest::from_bytes(data).map_err(enroll_err)?,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "JoinRequest(device=0x{}, name={:?})",
            hex::encode(self.inner.device.as_bytes()),
            self.inner.name
        )
    }
}

/// The operator's response to a join request — the payload the enrollment RPC
/// returns to the device.
#[pyclass(name = "JoinOutcome")]
#[derive(Clone)]
pub struct PyJoinOutcome {
    inner: JoinOutcome,
}

#[pymethods]
impl PyJoinOutcome {
    /// Parse canonical wire bytes.
    #[staticmethod]
    fn from_bytes(data: &[u8]) -> PyResult<Self> {
        Ok(Self {
            inner: JoinOutcome::from_bytes(data).map_err(enroll_err)?,
        })
    }

    /// Canonical wire bytes.
    fn to_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.to_bytes())
    }

    /// `True` if the device was admitted.
    #[getter]
    fn is_admitted(&self) -> bool {
        matches!(self.inner, JoinOutcome::Admitted { .. })
    }

    /// The stable reject code (`1..=7`) if rejected, else `None`.
    #[getter]
    fn reject_code(&self) -> Option<u16> {
        match &self.inner {
            JoinOutcome::Rejected { code, .. } => Some(*code),
            JoinOutcome::Admitted { .. } => None,
        }
    }

    /// The human reject message if rejected, else `None`.
    #[getter]
    fn reject_message(&self) -> Option<String> {
        match &self.inner {
            JoinOutcome::Rejected { message, .. } => Some(message.clone()),
            JoinOutcome::Admitted { .. } => None,
        }
    }

    /// Device-side: verify the admitted grant anchors at the invited mesh root
    /// (`invite_root`) and binds to this `device`, returning the
    /// `DelegationChain`. Raises if the outcome was a rejection, or the grant is
    /// untrusted (wrong root / wrong device) — defending the joiner against a
    /// rogue operator.
    ///
    /// `&self` despite the `into_` name: a `#[pymethods]` method on a pyclass
    /// can't consume `self` (the object is Python-owned), and the Python-facing
    /// name deliberately mirrors the SDK's `JoinOutcome::into_chain` (pinned by
    /// the `.pyi` stub and callers).
    #[allow(clippy::wrong_self_convention)]
    fn into_chain(&self, device: &[u8], invite_root: &[u8]) -> PyResult<PyDelegationChain> {
        let device_id = entity_id_from_bytes(device)?;
        let root_id = entity_id_from_bytes(invite_root)?;
        let chain = self
            .inner
            .clone()
            .into_chain(&device_id, &root_id)
            .map_err(enroll_err)?;
        Ok(PyDelegationChain::from_inner(chain))
    }

    fn __repr__(&self) -> String {
        match &self.inner {
            JoinOutcome::Admitted { .. } => "JoinOutcome(admitted)".to_string(),
            JoinOutcome::Rejected { code, message } => {
                format!("JoinOutcome(rejected, code={code}, message={message:?})")
            }
        }
    }
}

/// One enrolled device in the operator's inventory.
#[pyclass(name = "DeviceRecord")]
#[derive(Clone)]
pub struct PyDeviceRecord {
    inner: DeviceRecord,
}

#[pymethods]
impl PyDeviceRecord {
    /// The device entity-id (32 bytes).
    #[getter]
    fn device<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.device.as_bytes())
    }

    #[getter]
    fn name(&self) -> String {
        self.inner.name.clone()
    }

    #[getter]
    fn tags(&self) -> Vec<String> {
        self.inner.tags.clone()
    }

    #[getter]
    fn enrolled_at(&self) -> u64 {
        self.inner.enrolled_at
    }

    /// Unix-seconds the device was revoked, or `None` while active.
    #[getter]
    fn revoked_at(&self) -> Option<u64> {
        self.inner.revoked_at
    }

    #[getter]
    fn is_revoked(&self) -> bool {
        self.inner.is_revoked()
    }

    fn __repr__(&self) -> String {
        format!(
            "DeviceRecord(name={:?}, device=0x{}, revoked={})",
            self.inner.name,
            hex::encode(self.inner.device.as_bytes()),
            self.inner.is_revoked()
        )
    }
}

/// The operator side: mint invites, approve join requests into `root → device`
/// delegations, and manage the device inventory — composing the enrollment
/// authority + device registry + revocation store for one mesh root.
#[pyclass(name = "OperatorEnrollment")]
pub struct PyOperatorEnrollment {
    inner: Arc<OperatorEnrollment>,
}

impl PyOperatorEnrollment {
    /// Shared handle to the underlying facade — used by the live
    /// `NetMesh.serve_enrollment_auto` bridge to hand the coordinator to the
    /// nRPC handler.
    pub(crate) fn arc(&self) -> Arc<OperatorEnrollment> {
        self.inner.clone()
    }
}

#[pymethods]
impl PyOperatorEnrollment {
    /// Build a coordinator for the `root` `Identity` handle, with explicit
    /// device-registry and revocation-store paths.
    #[new]
    fn new(root: &Identity, registry_path: &str, revocation_path: &str) -> Self {
        Self {
            inner: Arc::new(OperatorEnrollment::new(
                to_sdk(root),
                PathBuf::from(registry_path),
                PathBuf::from(revocation_path),
            )),
        }
    }

    /// Build using the per-user default store paths (the same machine-shared
    /// files the CLI and a `net wrap` provider converge on). Raises if neither
    /// path resolves.
    #[staticmethod]
    fn with_default_paths(root: &Identity) -> PyResult<Self> {
        OperatorEnrollment::with_default_paths(to_sdk(root))
            .map(|inner| Self {
                inner: Arc::new(inner),
            })
            .ok_or_else(|| enroll_err("no default store paths could be resolved"))
    }

    /// The mesh root entity-id (32 bytes).
    #[getter]
    fn root_id<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.root_id().as_bytes())
    }

    /// The displayed fingerprint of the mesh root.
    fn root_fingerprint(&self) -> String {
        self.inner.root_fingerprint()
    }

    /// Mint an invite for this mesh valid for `ttl_seconds`, tracking it so a
    /// later `approve` can match a request to it. `rendezvous` is the transport
    /// locator devices dial (e.g. `Mesh.rendezvous_string()`).
    fn invite(&self, rendezvous: &str, ttl_seconds: u64) -> PyInviteToken {
        PyInviteToken {
            inner: self
                .inner
                .invite(rendezvous.to_string(), Duration::from_secs(ttl_seconds)),
        }
    }

    /// Approve an arriving request (auto — invite-as-authorization), reading
    /// the system clock: run the fail-closed checks, record the device, retire
    /// the single-use invite, and return the `root → device` `DelegationChain`.
    /// Raises on any rejection (unknown/expired/wrong invite, bad signature).
    #[pyo3(signature = (request, grant_ttl_seconds, max_depth=None))]
    fn approve(
        &self,
        py: Python<'_>,
        request: &PyJoinRequest,
        grant_ttl_seconds: u64,
        max_depth: Option<u8>,
    ) -> PyResult<PyDelegationChain> {
        let depth = max_depth.unwrap_or(DEFAULT_DELEGATION_DEPTH);
        let ttl = Duration::from_secs(grant_ttl_seconds);
        let enrollment = py
            .detach(|| self.inner.approve(&request.inner, ttl, depth))
            .map_err(enroll_err)?;
        Ok(PyDelegationChain::from_inner(enrollment.chain))
    }

    /// The **server-side** handler: turn serialized `JoinRequest` bytes into
    /// serialized `JoinOutcome` bytes (auto — invite-as-authorization). This is
    /// what the enrollment RPC moves; a Python plugin can serve enrollment by
    /// feeding it received request bytes and returning the outcome bytes. Never
    /// raises — a malformed request or a rejection is a coded `JoinOutcome`.
    #[pyo3(signature = (request_bytes, grant_ttl_seconds, max_depth=None))]
    fn handle_join_request<'py>(
        &self,
        py: Python<'py>,
        request_bytes: &[u8],
        grant_ttl_seconds: u64,
        max_depth: Option<u8>,
    ) -> Bound<'py, PyBytes> {
        let depth = max_depth.unwrap_or(DEFAULT_DELEGATION_DEPTH);
        let ttl = Duration::from_secs(grant_ttl_seconds);
        let req = request_bytes.to_vec();
        let out = py.detach(|| self.inner.handle_join_request(&req, ttl, depth));
        PyBytes::new(py, &out)
    }

    /// Revoke a device: raise its revocation floor (kills all current
    /// delegations) and stamp the inventory. Reads the system clock.
    fn revoke(&self, py: Python<'_>, device: &[u8]) -> PyResult<()> {
        let id = entity_id_from_bytes(device)?;
        py.detach(|| self.inner.revoke(&id)).map_err(enroll_err)
    }

    /// The enrolled devices in the inventory.
    fn devices(&self, py: Python<'_>) -> PyResult<Vec<PyDeviceRecord>> {
        let records = py.detach(|| self.inner.devices()).map_err(enroll_err)?;
        Ok(records
            .into_iter()
            .map(|inner| PyDeviceRecord { inner })
            .collect())
    }

    /// Prune a device from the inventory entirely (orthogonal to revoking its
    /// floor). Returns whether a record existed.
    fn forget(&self, py: Python<'_>, device: &[u8]) -> PyResult<bool> {
        let id = entity_id_from_bytes(device)?;
        py.detach(|| self.inner.forget(&id)).map_err(enroll_err)
    }

    /// Outstanding (minted, unredeemed, unexpired at `now`) invites.
    fn pending_invites(&self, now: u64) -> Vec<PyInviteToken> {
        self.inner
            .pending_invites(now)
            .into_iter()
            .map(|inner| PyInviteToken { inner })
            .collect()
    }
}

/// A device's **persisted** enrollment — its own key + the `root → device`
/// grant it received — so it survives restarts without re-pairing. The device
/// seed stays in Rust (H8); [`Self::device`] hands back an opaque `Identity`.
#[pyclass(name = "DeviceEnrollment")]
#[derive(Clone)]
pub struct PyDeviceEnrollment {
    inner: DeviceEnrollment,
}

#[pymethods]
impl PyDeviceEnrollment {
    /// Bundle a device `Identity` handle with the `root → device` chain it
    /// received from `join`, the operator's `rendezvous` locator (from the
    /// invite, for renewal), and the unix-seconds it enrolled.
    #[new]
    fn new(
        device: &Identity,
        chain: &PyDelegationChain,
        rendezvous: &str,
        enrolled_at: u64,
    ) -> Self {
        Self {
            inner: DeviceEnrollment::new(
                to_sdk(device),
                chain.inner_chain(),
                rendezvous.to_string(),
                enrolled_at,
            ),
        }
    }

    /// Load a persisted enrollment from `path`. `None` if none is saved yet;
    /// raises on a corrupt file.
    #[staticmethod]
    fn load(py: Python<'_>, path: &str) -> PyResult<Option<Self>> {
        let owned = path.to_string();
        let loaded = py
            .detach(|| DeviceEnrollment::load(&owned))
            .map_err(enroll_err)?;
        Ok(loaded.map(|inner| Self { inner }))
    }

    /// Persist to `path` (`0600`, atomic). Overwrites — e.g. after a renewal.
    fn save(&self, py: Python<'_>, path: &str) -> PyResult<()> {
        let owned = path.to_string();
        py.detach(|| self.inner.save(&owned)).map_err(enroll_err)
    }

    /// The device's opaque `Identity` handle (its private seed stays in Rust) —
    /// use it to extend the grant to a gateway.
    #[getter]
    fn device(&self) -> Identity {
        to_py_identity(self.inner.device())
    }

    /// The `root → device` delegation chain.
    #[getter]
    fn chain(&self) -> PyDelegationChain {
        PyDelegationChain::from_inner(self.inner.chain().clone())
    }

    /// The operator's rendezvous locator — where the device dials to renew.
    #[getter]
    fn rendezvous(&self) -> String {
        self.inner.rendezvous().to_string()
    }

    /// The mesh root the grant anchors at (32 bytes).
    #[getter]
    fn root<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.root().as_bytes())
    }

    #[getter]
    fn enrolled_at(&self) -> u64 {
        self.inner.enrolled_at()
    }

    /// Unix-seconds the grant expires.
    #[getter]
    fn expires_at(&self) -> u64 {
        self.inner.expires_at()
    }

    /// Whether the grant still verifies + is unexpired. Pass a
    /// `RevocationRegistry` (an empty one is fine device-side — the provider
    /// enforces revocation on invoke).
    #[pyo3(signature = (revocation, skew_seconds=0))]
    fn is_valid(&self, revocation: &PyRevocationRegistry, skew_seconds: u64) -> bool {
        self.inner.is_valid(&revocation.inner, skew_seconds)
    }

    /// Whether the grant is within `window_seconds` of expiry at `now` (unix
    /// secs) — the trigger for silent renewal.
    fn needs_renewal(&self, window_seconds: u64, now: u64) -> bool {
        self.inner.needs_renewal(window_seconds, now)
    }

    fn __repr__(&self) -> String {
        format!(
            "DeviceEnrollment(device=0x{}, expires_at={})",
            hex::encode(self.inner.device().entity_id().as_bytes()),
            self.inner.expires_at()
        )
    }
}

// -----------------------------------------------------------------------------
// Live mesh bridge — the pieces the `NetMesh` PyO3 methods call to drive the
// SDK `Mesh` over the raw `MeshNode` the Python binding holds. The wire
// orchestration lives once in the SDK (`net_sdk::mesh_enroll`); this just wraps
// the node in a `Mesh` and forwards (bridge doctrine H2).
// -----------------------------------------------------------------------------

/// Wrap a raw node in an SDK `Mesh` sharing the same live node. A fresh channel
/// registry is fine — nRPC dispatch lives on the node; the registry is
/// auxiliary bookkeeping the served handle keeps alive.
fn mesh_over(node: Arc<MeshNode>, identity: Option<SdkIdentity>) -> Mesh {
    Mesh::from_node_arc(node, Arc::new(ChannelConfigRegistry::new()), identity)
}

/// The invite `rendezvous` locator for `node` (addr + Noise pubkey + node id).
pub(crate) fn mesh_rendezvous_string(node: Arc<MeshNode>) -> String {
    mesh_over(node, None).rendezvous_string()
}

/// Device-side: enroll `device`'s key into the mesh named by `invite` over the
/// live `node`, returning the verified `root -> device` chain. Releases the GIL
/// for the network round-trip.
pub(crate) fn mesh_join(
    py: Python<'_>,
    node: Arc<MeshNode>,
    runtime: &Runtime,
    device: &Identity,
    invite: String,
    name: String,
    tags: Vec<String>,
) -> PyResult<PyDelegationChain> {
    let mesh = mesh_over(node, Some(to_sdk(device)));
    let chain = py
        .detach(move || runtime.block_on(mesh.join(&invite, name, tags)))
        .map_err(enroll_err)?;
    Ok(PyDelegationChain::from_inner(chain))
}

/// Device-side: renew the grant carried by `enrollment` over the live `node`,
/// returning the verified **fresh** `root -> device` chain. Releases the GIL for
/// the network round-trip.
pub(crate) fn mesh_renew(
    py: Python<'_>,
    node: Arc<MeshNode>,
    runtime: &Runtime,
    enrollment: &PyDeviceEnrollment,
) -> PyResult<PyDelegationChain> {
    let mesh = mesh_over(node, Some(enrollment.inner.device().clone()));
    let rendezvous = enrollment.inner.rendezvous().to_string();
    let chain = enrollment.inner.chain().clone();
    let renewed = py
        .detach(move || runtime.block_on(mesh.renew(&rendezvous, &chain)))
        .map_err(enroll_err)?;
    Ok(PyDelegationChain::from_inner(renewed))
}

/// Make sure there is a working session to the node `rendezvous` names,
/// re-dialing only when needed (see `net_sdk::Mesh::ensure_attached_via`).
/// Releases the GIL for the handshake.
pub(crate) fn mesh_ensure_attached(
    py: Python<'_>,
    node: Arc<MeshNode>,
    runtime: &Runtime,
    rendezvous: &str,
) -> PyResult<()> {
    let rv = net_sdk::mesh_enroll::Rendezvous::decode(rendezvous)
        .ok_or_else(|| PyValueError::new_err("malformed rendezvous locator"))?;
    let mesh = mesh_over(node, None);
    py.detach(move || {
        runtime.block_on(mesh.ensure_attached_via(&rv.addr, &rv.noise_pubkey, rv.node_id))
    })
    .map_err(|e| PyRuntimeError::new_err(format!("ensure_attached failed: {e}")))
}

/// Operator-side: serve the full device lifecycle on the live `node` (auto —
/// the invite is the authorization): **enroll** (join) + **renew**. Returns a
/// handle that must be held to keep the services open.
pub(crate) fn mesh_serve_enrollment_auto(
    node: Arc<MeshNode>,
    runtime: &Runtime,
    operator: Arc<OperatorEnrollment>,
    grant_ttl: Duration,
    max_depth: u8,
) -> PyResult<PyEnrollmentServeHandle> {
    let mesh = mesh_over(node, None);
    // `serve_rpc` spawns a bridge task, so it needs a runtime context.
    let _guard = runtime.enter();
    let enroll = mesh
        .serve_enrollment_auto(operator.clone(), grant_ttl, max_depth)
        .map_err(enroll_err)?;
    let renew = mesh
        .serve_renewal_auto(operator, grant_ttl, max_depth)
        .map_err(enroll_err)?;
    Ok(PyEnrollmentServeHandle::registered(
        mesh,
        vec![enroll, renew],
    ))
}

/// Operator-side, **approver-gated** enrollment on the live `node`: every
/// valid join request is handed to `approver` before it is admitted. Serves
/// enrollment only (no renewal). Added by the SDK audit (2026-10-11): the
/// approver-gated mode existed only in Rust.
pub(crate) fn mesh_serve_enrollment(
    node: Arc<MeshNode>,
    runtime: &Runtime,
    operator: Arc<OperatorEnrollment>,
    grant_ttl: Duration,
    max_depth: u8,
    approver: Py<PyAny>,
    budget: Duration,
) -> PyResult<PyEnrollmentServeHandle> {
    let mesh = mesh_over(node, None);
    let _guard = runtime.enter();
    let approver = Arc::new(approver);
    let approve = move |request: JoinRequest| {
        let approver = Arc::clone(&approver);
        async move {
            tokio::time::timeout(budget, ask_py_approver(approver, request))
                .await
                .unwrap_or(false)
        }
    };
    let enroll = mesh
        .serve_enrollment(operator, grant_ttl, max_depth, approve)
        .map_err(enroll_err)?;
    Ok(PyEnrollmentServeHandle::registered(mesh, vec![enroll]))
}

/// `awaitable` as a coroutine object. The dispatcher hands it to
/// `asyncio.run_coroutine_threadsafe`, which accepts only coroutines: an
/// approver returning another `Awaitable[bool]` (a Future, a Task, an object
/// with `__await__`) was rejected and the request failed closed (cubic review
/// of PR #1228). Wrap those in `async def _(aw): return await aw`.
fn as_coroutine<'py>(
    py: Python<'py>,
    awaitable: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let is_coro: bool = py
        .import("asyncio")?
        .call_method1("iscoroutine", (awaitable,))?
        .extract()?;
    if is_coro {
        return Ok(awaitable.clone());
    }
    let helper = pyo3::types::PyModule::from_code(
        py,
        c"async def await_any(aw):\n    return await aw\n",
        c"net_enrollment_await.py",
        c"net_enrollment_await",
    )?;
    helper.getattr("await_any")?.call1((awaitable,))
}

/// Ask the Python approver about one request. Fails closed: anything but an
/// explicit `True` (returned, or awaited from a coroutine) is a denial, which
/// leaves the invite unburned. The call runs on a blocking thread, so a sync
/// approver that prompts a human never stalls the runtime; a coroutine runs
/// on the async bridge's dispatcher loop.
async fn ask_py_approver(approver: Arc<Py<PyAny>>, request: JoinRequest) -> bool {
    let admits = |answer: &Bound<'_, PyAny>| answer.extract::<bool>().unwrap_or(false);
    crate::async_bridge::run_handler_coro(
        // A sync approver has answered already: there is nothing to await,
        // so its answer takes the "no coroutine" way out.
        move |py| -> Result<Py<PyAny>, bool> {
            let result = approver
                .call1(py, (PyJoinRequest { inner: request },))
                .map_err(|_| false)?;
            let answer = result.bind(py);
            if answer.hasattr("__await__").map_err(|_| false)? {
                as_coroutine(py, answer)
                    .map(Bound::unbind)
                    .map_err(|_| false)
            } else {
                Err(admits(answer))
            }
        },
        move |py, result| match result {
            Ok(answer) => admits(answer.bind(py)),
            Err(CoroFailure::Start(answer)) => answer,
            Err(CoroFailure::Dispatch(_) | CoroFailure::Raised(_)) => false,
        },
    )
    .await
    .unwrap_or(false)
}

/// Keeps the served enrollment services alive. Dropping it (or calling
/// [`Self::stop`]) unregisters them.
#[pyclass(name = "EnrollmentServeHandle")]
pub struct PyEnrollmentServeHandle {
    // The `Mesh` holds the channel registry the services registered against and
    // each `ServeHandle` holds one dispatcher registration (enroll + renew) —
    // all must outlive the services.
    // A lock, not `&mut self` (SDK audit 2026-10-11): see `NetMesh.node`.
    inner: Arc<parking_lot::Mutex<Option<EnrollmentServices>>>,
    /// The node's hold on the services (`keepalive`): they stay up until
    /// `stop()` or the mesh's `shutdown()`, not until this handle's
    /// refcount reaches zero.
    registration: crate::keepalive::Registration,
}

/// The mesh the enrollment services registered against, and their
/// registrations (enroll, and renew on the auto path).
type EnrollmentServices = (Mesh, Vec<ServeHandle>);

impl PyEnrollmentServeHandle {
    fn registered(mesh: Mesh, handles: Vec<ServeHandle>) -> Self {
        let node = Arc::clone(mesh.node());
        let inner = Arc::new(parking_lot::Mutex::new(Some((mesh, handles))));
        let registration = crate::keepalive::hold(&node, &inner, None);
        Self {
            inner,
            registration,
        }
    }
}

#[pymethods]
impl PyEnrollmentServeHandle {
    /// Stop serving enrollment (unregister the service).
    fn stop(&self) {
        let taken = self.inner.lock().take();
        drop(taken);
        self.registration.forget();
    }

    /// Whether the service is still registered.
    #[getter]
    fn serving(&self) -> bool {
        self.inner.lock().is_some()
    }

    fn __repr__(&self) -> String {
        format!(
            "EnrollmentServeHandle(serving={})",
            self.inner.lock().is_some()
        )
    }
}
