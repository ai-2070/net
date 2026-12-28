//! SSDK — the subnet **authority** facade (`SUBNET_AUTH_SDK_PLAN.md`).
//!
//! Topology stays in [`crate::subnets`]; this module is the authority
//! plane, and it has exactly two layers:
//!
//! **The ordinary application surface is two verbs.** A provider serves
//! against a *named export* configured at mesh construction, and a
//! caller invokes with its existing organization authority:
//!
//! ```ignore
//! // mesh construction (operator configuration):
//! let mesh = MeshBuilder::new(addr, &psk)?
//!     .subnet_authority(authority_config)
//!     .subnet_attachment(attachment)
//!     .subnet_export("factory-export", SubnetExportAccess::Granted, subnet_ref, 0)
//!     .build().await?;
//!
//! // provider — names the export, constructs no authority objects:
//! mesh.serve_subnet_exported("fleet.telemetry", "factory-export",
//!     |caller: OrgCaller, req: Request| async move { Ok(answer(caller, req)) })?;
//!
//! // caller — organization credentials only:
//! let resp: Response = org.call_exported("fleet.telemetry", &request).await?;
//! ```
//!
//! Neither verb accepts roots, credentials, boundaries, topology epochs,
//! or a [`SubnetRef`]. The export *name* is a provider-local
//! configuration label: never announced, never accepted from callers.
//!
//! **Everything else is administration**, under [`admin`]: installing
//! gateway credential-set bytes, declaring boundaries, applying signed
//! control facts. Signed artifacts cross this facade as opaque canonical
//! wire bytes minted by `net-mesh subnet …`; nothing here signs, and no
//! signing key type is re-exported. Native Rust applications that
//! intentionally need the low-level issuer API use the core crate.
//!
//! # Errors
//!
//! Local construction/decode/install failures are
//! [`SubnetProvisionError`], whose display form is the stable
//! `subnet:<kind>` envelope bindings classify on — the kind is either a
//! core [`SubnetAuthError`] reason code (single-sourced from the core's
//! own `Display`) or one of the local DTO/configuration kinds in
//! [`LOCAL_PROVISION_KINDS`]. Network call errors continue through
//! `OrgSdkError`/`RpcError`; there is no second remote denial taxonomy.

use std::sync::Arc;

use net::adapter::net::subnet::SubnetAuthError;
use net::adapter::net::MeshNode;

// The minimum public types needed to configure a named export and
// observe outcomes. Deliberately absent: grants, floors, presentations,
// keypairs — issuance and verification are not runtime SDK operations.
pub use net::adapter::net::subnet::{
    SubnetAuthorityConfig, SubnetControlOutcome, SubnetExportBinding, SubnetFactKind, SubnetRef,
    TopologySubnetId,
};

pub use net::adapter::net::subnet::admission_wire::SubnetAdmissionError;

// The subnet provisioning surface now lives in the CORE
// (`net::adapter::net::subnet::provision`) and is re-exported here
// verbatim — ONE definition, two reachable places (review-10 P1-7).
//
// It moved down because base `libnet`'s JSON constructor could not
// reach it: the core cannot depend on the SDK, so Go and C — which both
// receive their node from that constructor — had no way to declare
// subnet trust anchors, a security attachment, or a control channel at
// all. Nothing in it needed the SDK; it is pure conversion and
// validation over core authority types.
//
// This module keeps what genuinely belongs above the core: the `admin`
// verbs over a live node handle, the `Mesh::serve_subnet_exported`
// provider verb, and the cross-language fixture projection below.
pub use net::adapter::net::subnet::provision::{
    dto, fact_kind_wire, validate_subnet_authorities, NamedSubnetExport, NamedSubnetExports,
    SubnetExportAccess, SubnetProvisionError, LOCAL_PROVISION_KINDS,
};

/// The canonical relative path of the committed cross-language
/// stable-kind fixture, from the core crate root.
pub const STABLE_KINDS_FIXTURE_PATH: &str = "tests/cross_lang_subnet/stable_kinds.json";

/// Render the cross-language stable-kind fixture EXACTLY as it is
/// committed — the single renderer (review-10 P3-1).
///
/// `gen_subnet_kind_fixture` writes this string verbatim and the
/// fixture test byte-compares the committed file against it, so the
/// "committed output is exact" claim is a byte equality rather than a
/// field-by-field comparison that unexpected keys, reordering, or
/// formatting drift could slip past.
///
/// Deterministic by construction: no timestamps, no randomness, no
/// map iteration order — `serde_json`'s pretty printer over a literal
/// object, plus a trailing newline.
pub fn render_stable_kind_fixture() -> String {
    let fact_kinds = [
        SubnetFactKind::Descriptor,
        SubnetFactKind::GatewayAdvertisement,
        SubnetFactKind::ExportPolicy,
        SubnetFactKind::RevocationFloor,
        SubnetFactKind::SubjectFloor,
    ]
    .map(fact_kind_wire);

    let fixture = serde_json::json!({
        "version": 1,
        "prefix": "subnet:",
        "auth_kinds": subnet_auth_kinds(),
        "local_kinds": LOCAL_PROVISION_KINDS,
        "fact_kinds": fact_kinds,
        "access": ["sameOrg", "granted"],
    });
    let mut body = serde_json::to_string_pretty(&fixture).expect("fixture serializes");
    body.push('\n');
    body
}

/// Every core [`SubnetAuthError`] reason code, in canonical order.
///
/// A thin projection of the core's own [`SubnetAuthError::ALL`] +
/// [`SubnetAuthError::wire_kind`] (review-10 P2-2). This used to keep a
/// SECOND copy of every token, so the generated fixture and every
/// language consumer stayed green while an intermediate core spelling
/// changed underneath them — the fixture guard only spot-checked the
/// first and last codes against the core. There is now exactly one
/// spelling table, in the core, and `Display` renders through it too.
pub fn subnet_auth_kinds() -> Vec<&'static str> {
    SubnetAuthError::ALL
        .iter()
        .map(SubnetAuthError::wire_kind)
        .collect()
}

// The cross-language S4 scenario generator. Gated behind `fixtures`
// (and `test`) so it is NOT compiled into a production dependency —
// it mints credentials and writes them to disk.
#[cfg(any(test, feature = "fixtures"))]
pub mod fixtures;

// ---------------------------------------------------------------------------
// Administration — explicitly advanced (plan §3.4/§6)
// ---------------------------------------------------------------------------

/// Runtime subnet administration. Everything here is an operator
/// surface, deliberately NOT placed beside ordinary service calls:
/// installing gateway credentials, declaring boundaries, and applying
/// signed control facts are authority-state mutations, and the ordinary
/// application never performs them.
///
/// All three are node-based seams (bindings hold `Arc<MeshNode>`).
/// Artifacts arrive as opaque canonical wire bytes; every decode
/// happens here, in Rust, before any node state is touched.
pub mod admin {
    use super::*;
    use net::adapter::net::subnet::{SubnetBoundarySet, SubnetCredentialSet};

    /// Decode and install this node's own gateway credential sets —
    /// WHOLESALE REPLACE: the substrate compiles and atomically
    /// publishes the complete set, so pass every currently-held
    /// credential, not a delta.
    ///
    /// Fail-closed ordering: every artifact is decoded BEFORE anything
    /// is installed, so a malformed byte string in the batch mutates no
    /// node state at all.
    pub fn install_gateway_credentials_node(
        node: &Arc<MeshNode>,
        credential_sets: &[Vec<u8>],
    ) -> Result<(), SubnetProvisionError> {
        let mut decoded = Vec::with_capacity(credential_sets.len());
        for bytes in credential_sets {
            decoded.push(SubnetCredentialSet::from_bytes(bytes)?);
        }
        node.install_subnet_gateway_credentials(&decoded)?;
        Ok(())
    }

    /// Declare this node's protected boundary inventory — also
    /// wholesale: the set replaces the previous declaration.
    ///
    /// The core declaration is infallible after construction
    /// ([`SubnetBoundarySet::new`] sorts and deduplicates), so the
    /// `Result` covers only future DTO/path conversion at this seam —
    /// it never fabricates a declaration-time authorization failure.
    pub fn declare_boundaries_node(
        node: &Arc<MeshNode>,
        authority: net::adapter::net::identity::EntityId,
        topology_epoch: u32,
        boundaries: Vec<TopologySubnetId>,
    ) -> Result<(), SubnetProvisionError> {
        node.declare_subnet_boundaries(SubnetBoundarySet::new(
            authority,
            topology_epoch,
            boundaries,
        ));
        Ok(())
    }

    /// Apply one signed control fact from its outer wire frame — the
    /// ONE door every arrival path shares (floors and the three
    /// descriptive kinds alike). `applied: false` in the outcome is an
    /// authenticated stale/idempotent result, not a failure.
    pub fn apply_control_fact_node(
        node: &Arc<MeshNode>,
        fact: &[u8],
    ) -> Result<SubnetControlOutcome, SubnetProvisionError> {
        Ok(node.apply_subnet_control_fact(fact)?)
    }
}

impl crate::mesh::Mesh {
    /// Attach this node to `subnet` at the peer `at`: present the credentials it
    /// was issued, in wire bytes (`net-mesh subnet issue-direct`), and wait for
    /// the peer's verdict.
    ///
    /// Attachment is per peer and per session. A service that takes calls from
    /// named subnets (`serve_org_from`) refuses this node until it has attached
    /// there, and again after a reconnect. A node has one attachment at a peer:
    /// attaching elsewhere replaces it.
    ///
    /// [`Self::stay_in_subnet`] does all of this by itself.
    pub async fn attach_to_subnet_at(
        &self,
        at: u64,
        credentials: &[u8],
        subnet: SubnetRef,
        timeout: std::time::Duration,
    ) -> Result<(), SubnetAdmissionError> {
        let set = net::adapter::net::subnet::SubnetCredentialSet::from_bytes(credentials)
            .map_err(|e| SubnetAdmissionError::Local(e.to_string()))?;
        let rights = net::adapter::net::subnet::SubnetRights::ATTACH;
        (self
            .node()
            .present_subnet_credentials(at, &set, subnet, rights, timeout))
        .await
    }

    /// Attach this node to `subnet` at every peer it has a session with, now
    /// and later, and again after each reconnect. `credentials` is as for
    /// [`Self::attach_to_subnet_at`], and reaches every native peer that knows
    /// the subnet's authority. The mesh has to be started.
    ///
    /// Returns at once. A protected call to a peer where the attachment is just
    /// being made waits for it, 300 ms at most; [`Self::wait_in_subnet`] tells
    /// how it went. A refusal is tried again after a while, up to a minute.
    ///
    /// Call it again with new credentials before the old ones expire.
    pub fn stay_in_subnet(
        &self,
        credentials: &[u8],
        subnet: SubnetRef,
    ) -> Result<(), SubnetAdmissionError> {
        let set = net::adapter::net::subnet::SubnetCredentialSet::from_bytes(credentials)
            .map_err(|e| SubnetAdmissionError::Local(e.to_string()))?;
        self.node().stay_in_subnet(set, subnet);
        Ok(())
    }

    /// Wait until the peer `at` has admitted this node to the subnet of
    /// [`Self::stay_in_subnet`]. Ends early if it refuses.
    pub async fn wait_in_subnet(
        &self,
        at: u64,
        timeout: std::time::Duration,
    ) -> Result<(), SubnetAdmissionError> {
        self.node().wait_in_subnet(at, timeout).await
    }

    /// Stop [`Self::stay_in_subnet`] and withdraw from the peers. Returns
    /// whether it was on.
    pub async fn leave_subnet(&self) -> bool {
        self.node().leave_subnet().await
    }
}

// ---------------------------------------------------------------------------
// The provider verb (plan §3.5) — needs the org admission plane
// ---------------------------------------------------------------------------

#[cfg(feature = "cortex")]
mod serve {
    use bytes::Bytes;

    use super::*;
    use crate::mesh::Mesh;
    use crate::mesh_rpc::{
        Codec, ServeError, ServeHandle, NRPC_TYPED_BAD_REQUEST, NRPC_TYPED_HANDLER_ERROR,
    };
    use crate::org::{OrgCaller, OrgHandlerError};
    use net::adapter::net::behavior::org_admission::OrgAdmission;

    /// Register a subnet-exported service on a NODE against a NAMED
    /// export — the one implementation of the exported serve pipeline;
    /// [`Mesh::serve_subnet_exported_bytes`] delegates here and so does
    /// every language binding (each passing the checked
    /// [`NamedSubnetExports`] it retains beside its `Arc<MeshNode>`).
    ///
    /// Resolution is one immutable map lookup, and an unknown name
    /// fails HERE — before any registration or announcement. The seam
    /// owns the canonical request/reply channel registration (the same
    /// shared `install_rpc_service_defaults` path `serve_org` uses),
    /// the verified-`OrgCaller` projection, the trivial v1 provider
    /// policy (the application decision is the handler, which holds the
    /// verified facts), and raw handler error mapping. Low-level Rust
    /// callers that need a pre-replay-insert provider-policy veto or a
    /// dynamic binding keep `MeshNode::serve_rpc_subnet_exported`.
    ///
    /// `#[doc(hidden)]` — applications use
    /// [`Mesh::serve_subnet_exported`]; this is the binding seam.
    #[doc(hidden)]
    pub fn serve_subnet_exported_bytes_node<F, Fut>(
        node: std::sync::Arc<MeshNode>,
        named_exports: &NamedSubnetExports,
        service: &str,
        export_name: &str,
        handler: F,
    ) -> Result<ServeHandle, ServeError>
    where
        F: Fn(OrgCaller, Bytes) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Bytes, OrgHandlerError>> + Send + 'static,
    {
        let Some((access, binding)) = named_exports.resolve(export_name) else {
            // The stable kind rides the registration error so bindings
            // classify without a second error taxonomy; nothing was
            // registered or announced.
            return Err(ServeError::InvalidProtectedRegistration(format!(
                "subnet:{}: no configured subnet export named {export_name:?}",
                SubnetProvisionError::UnknownExportName.wire_kind(),
            )));
        };
        let admission = match access {
            SubnetExportAccess::SameOrg => OrgAdmission::OwnerDelegated,
            SubnetExportAccess::Granted => OrgAdmission::CrossOrgGranted,
        };
        let raw = crate::org::org_bytes_handler(handler);
        crate::org::auto_register_org_channels(&node, service);
        node.serve_rpc_subnet_exported(
            service,
            raw,
            admission,
            binding.clone(),
            std::sync::Arc::new(|_| true),
        )
    }

    impl Mesh {
        /// Serve a subnet-exported, organization-protected service
        /// against a named export configured at mesh construction
        /// (`SUBNET_AUTH_SDK_PLAN.md` §3.5).
        ///
        /// The ordinary provider surface: name the service, name the
        /// export, provide the handler. No authority objects are
        /// constructed in application code — the export was resolved
        /// into a checked binding when the mesh was built, and dispatch
        /// revalidates the exact crossing against this node's LIVE
        /// gateway authority on every call, before organization
        /// admission. Announcement visibility is always public; the
        /// external caller proves org authority and never joins this
        /// node's subnet.
        pub fn serve_subnet_exported<Req, Resp, F, Fut>(
            &self,
            service: &str,
            export_name: &str,
            handler: F,
        ) -> Result<ServeHandle, ServeError>
        where
            Req: serde::de::DeserializeOwned + Send + Sync + 'static,
            Resp: serde::Serialize + Send + Sync + 'static,
            F: Fn(OrgCaller, Req) -> Fut + Send + Sync + 'static,
            Fut: std::future::Future<Output = Result<Resp, String>> + Send + 'static,
        {
            let codec = Codec::Json;
            let inner = std::sync::Arc::new(handler);
            self.serve_subnet_exported_bytes(service, export_name, move |caller, body: Bytes| {
                let inner = inner.clone();
                async move {
                    let req: Req =
                        codec
                            .decode(&body)
                            .map_err(|e| OrgHandlerError::Application {
                                code: NRPC_TYPED_BAD_REQUEST,
                                message: format!("subnet-exported handler: bad request: {e}"),
                            })?;
                    let resp = inner(caller, req).await.map_err(|message| {
                        OrgHandlerError::Application {
                            code: NRPC_TYPED_HANDLER_ERROR,
                            message,
                        }
                    })?;
                    let out = codec.encode(&resp).map_err(|e| {
                        OrgHandlerError::Internal(format!(
                            "subnet-exported handler: response encode: {e}"
                        ))
                    })?;
                    Ok(Bytes::from(out))
                }
            })
        }

        /// [`serve_subnet_exported`](Self::serve_subnet_exported)
        /// without the codec — bytes in, bytes out; the seam language
        /// bindings register against.
        pub fn serve_subnet_exported_bytes<F, Fut>(
            &self,
            service: &str,
            export_name: &str,
            handler: F,
        ) -> Result<ServeHandle, ServeError>
        where
            F: Fn(OrgCaller, Bytes) -> Fut + Send + Sync + 'static,
            Fut: std::future::Future<Output = Result<Bytes, OrgHandlerError>> + Send + 'static,
        {
            serve_subnet_exported_bytes_node(
                self.node().clone(),
                self.subnet_exports(),
                service,
                export_name,
                handler,
            )
        }
    }
}

#[cfg(feature = "cortex")]
pub use serve::serve_subnet_exported_bytes_node;

// ---------------------------------------------------------------------------
// Unit witnesses — the pure parts
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use net::adapter::net::identity::EntityKeypair;

    fn subnet_ref(seed: u8, levels: &[u8]) -> SubnetRef {
        SubnetRef {
            authority: EntityKeypair::from_bytes([seed; 32]).entity_id().clone(),
            path: TopologySubnetId::new(levels),
        }
    }

    fn export(name: &str) -> NamedSubnetExport {
        NamedSubnetExport {
            name: name.to_string(),
            access: SubnetExportAccess::Granted,
            subnet: subnet_ref(0xE1, &[3, 9]),
            topology_epoch: 0,
        }
    }

    #[test]
    fn named_exports_refuse_empty_and_duplicate_names() {
        assert_eq!(
            NamedSubnetExports::try_new([export("")]).unwrap_err(),
            SubnetProvisionError::EmptyExportName,
        );
        assert_eq!(
            NamedSubnetExports::try_new([export("a"), export("a")]).unwrap_err(),
            SubnetProvisionError::DuplicateExportName,
        );
        let ok = NamedSubnetExports::try_new([export("a"), export("b")]).expect("distinct names");
        assert!(ok.resolve("a").is_some());
        assert!(ok.resolve("missing").is_none());
    }

    #[test]
    fn authority_validation_refuses_the_configuration_mistakes() {
        let root = EntityKeypair::from_bytes([0xA0; 32]);
        let auth = |roots: Vec<_>, life| SubnetAuthorityConfig {
            authority: root.entity_id().clone(),
            roots,
            maximum_grant_lifetime_secs: life,
        };
        assert_eq!(
            validate_subnet_authorities(&[auth(vec![], 60)]).unwrap_err(),
            SubnetProvisionError::EmptyAuthorityRoots,
        );
        assert_eq!(
            validate_subnet_authorities(&[auth(
                vec![root.entity_id().clone(), root.entity_id().clone()],
                60
            )])
            .unwrap_err(),
            SubnetProvisionError::DuplicateAuthorityRoot,
        );
        assert_eq!(
            validate_subnet_authorities(&[auth(vec![root.entity_id().clone()], 0)]).unwrap_err(),
            SubnetProvisionError::ZeroGrantLifetime,
        );
        let dup = auth(vec![root.entity_id().clone()], 60);
        assert_eq!(
            validate_subnet_authorities(&[dup.clone(), dup]).unwrap_err(),
            SubnetProvisionError::DuplicateAuthority,
        );
    }

    /// The display envelope is exactly `subnet:<kind>` for every
    /// variant, and the local kind list is complete — an exhaustive
    /// match with no wildcard, so a new variant fails compilation
    /// until both this match and [`LOCAL_PROVISION_KINDS`] learn it.
    #[test]
    fn provision_error_display_is_the_stable_envelope() {
        use SubnetProvisionError as P;
        let locals = [
            P::EmptyExportName,
            P::DuplicateExportName,
            P::UnknownExportName,
            P::EmptyAuthorityRoots,
            P::DuplicateAuthorityRoot,
            P::DuplicateAuthority,
            P::ZeroGrantLifetime,
            P::InvalidIdHex,
            P::PathTooDeep,
            P::InvalidPathLevel,
            P::InvalidAccess,
        ];
        fn assert_covered(e: SubnetProvisionError) {
            use SubnetProvisionError as P;
            match e {
                P::Auth(_)
                | P::EmptyExportName
                | P::DuplicateExportName
                | P::UnknownExportName
                | P::EmptyAuthorityRoots
                | P::DuplicateAuthorityRoot
                | P::DuplicateAuthority
                | P::ZeroGrantLifetime
                | P::InvalidIdHex
                | P::PathTooDeep
                | P::InvalidPathLevel
                | P::InvalidAccess => {}
            }
        }
        let _ = assert_covered;
        assert_eq!(locals.len(), LOCAL_PROVISION_KINDS.len());
        for (e, kind) in locals.iter().zip(LOCAL_PROVISION_KINDS) {
            assert_eq!(e.to_string(), format!("subnet:{kind}"));
            assert_eq!(&e.wire_kind(), kind);
        }
        // Core codes pass through verbatim under the same prefix.
        let auth = P::Auth(SubnetAuthError::ScopeNotAncestor);
        assert_eq!(auth.to_string(), "subnet:scope_not_ancestor");
    }

    /// The fixture's core-kind list matches the core's own `Display`
    /// for EVERY variant — not a spot check of the two ends
    /// (review-10 P2-2).
    ///
    /// This is now a tautology by construction (`subnet_auth_kinds` IS
    /// the core's table), and that is the point: the assertion that
    /// used to need writing is the one the type system now makes
    /// unrepresentable. It stays as the regression that fails if anyone
    /// reintroduces a second spelling table here.
    #[test]
    fn subnet_auth_kinds_match_core_display() {
        let kinds = subnet_auth_kinds();
        assert_eq!(
            kinds.len(),
            SubnetAuthError::ALL.len(),
            "one entry per core variant",
        );
        for (kind, variant) in kinds.iter().zip(SubnetAuthError::ALL) {
            assert!(!kind.is_empty());
            assert_eq!(
                *kind,
                variant.to_string(),
                "the fixture token must be the core's own Display, verbatim",
            );
        }
    }

    #[test]
    fn dto_conversions_are_strict() {
        use dto::*;
        // Hex: wrong length, wrong chars.
        assert!(entity_id_from_hex("ab").is_err());
        assert!(entity_id_from_hex(&"g".repeat(64)).is_err());
        let ok = entity_id_from_hex(&"ab".repeat(32)).expect("64 hex chars");
        assert_eq!(ok.as_bytes()[0], 0xAB);

        // Paths: five levels refuse; four and empty pass.
        assert_eq!(
            SubnetPathDto {
                levels: vec![1, 2, 3, 4, 5]
            }
            .to_core()
            .unwrap_err(),
            SubnetProvisionError::PathTooDeep,
        );
        assert!(SubnetPathDto { levels: vec![] }.to_core().is_ok());
        assert!(SubnetPathDto {
            levels: vec![3, 9, 1, 4]
        }
        .to_core()
        .is_ok());

        // Access strings: both spellings of sameOrg, granted, nothing else.
        let named = |access: &str| SubnetNamedExportDto {
            name: "x".to_string(),
            access: access.to_string(),
            binding: SubnetExportBindingDto {
                subnet: SubnetRefDto {
                    authority_hex: "cd".repeat(32),
                    path: SubnetPathDto { levels: vec![3] },
                },
                topology_epoch: 0,
            },
        };
        assert!(named("sameOrg").to_core().is_ok());
        assert!(named("same_org").to_core().is_ok());
        assert!(named("granted").to_core().is_ok());
        assert_eq!(
            named("public").to_core().unwrap_err(),
            SubnetProvisionError::InvalidAccess,
        );
    }

    #[test]
    fn fact_kinds_project_to_stable_tokens() {
        assert_eq!(fact_kind_wire(SubnetFactKind::Descriptor), "descriptor");
        assert_eq!(
            fact_kind_wire(SubnetFactKind::GatewayAdvertisement),
            "gateway_advertisement"
        );
        assert_eq!(
            fact_kind_wire(SubnetFactKind::ExportPolicy),
            "export_policy"
        );
        assert_eq!(
            fact_kind_wire(SubnetFactKind::RevocationFloor),
            "revocation_floor"
        );
        assert_eq!(
            fact_kind_wire(SubnetFactKind::SubjectFloor),
            "subject_floor"
        );
    }
}
