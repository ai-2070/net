//! Delegated-invoke verification gate (`HERMES_INTEGRATION_PLAN.md` Phase 3,
//! Slice B).
//!
//! A wrapped tool's owner-scope gate admits callers one by one, by the identity
//! each has proven on its session. A call's own `origin_hash` is **spoofable
//! inside a channel** (`identity/origin.rs`: any peer admitted to the channel
//! can mint packets under an arbitrary origin) and proves nothing. An invoke that wants *same-root delegation* instead carries, in
//! request headers:
//!
//!   * [`HDR_DELEGATION`]     — a serialized [`DelegationChain`] (`root → … → leaf`)
//!   * [`HDR_DELEGATION_SIG`] — a fresh per-invoke signed envelope by the **leaf's** private key
//!
//! and this gate verifies, **fail-closed**: the chain roots at the owner root
//! the provider trusts + is unrevoked + valid, **and** the envelope signature
//! verifies against the chain's leaf over a request-binding challenge, within a
//! fresh time window and with a non-replayed nonce. The signature (not the
//! spoofable origin) is what proves the caller holds the leaf key — so a
//! captured chain can't be replayed by a member spoofing the leaf's origin.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

use net_sdk::delegation::{DelegationChain, RevocationRegistry};
use net_sdk::identity::EntityId;
use net_sdk::revocation::RevocationStore;
use net_sdk::Identity;

/// Request header carrying the serialized [`DelegationChain`] (`root → leaf`).
pub const HDR_DELEGATION: &str = "net-delegation";
/// Request header carrying the per-invoke signed envelope (ts + nonce + sig).
pub const HDR_DELEGATION_SIG: &str = "net-delegation-sig";

/// Domain separator for the per-invoke challenge — versioned so a change to
/// the signed layout is a distinct namespace, not a silent cross-version
/// collision.
///
/// v2 binds the intended provider (BUG_AUDIT_2026_11_14 DELEGATION-01). The
/// v1 challenge signed the tool, arguments, timestamp and nonce but no
/// destination, so a provider that received a delegated invoke could forward
/// it unchanged to another provider exposing the same service under the same
/// root: that provider's replay cache had never seen the nonce, and it ran the
/// call as the leaf. v1 is not accepted (no compatibility window): its
/// signatures do not verify against the v2 challenge.
const CHALLENGE_DOMAIN: &[u8] = b"net-mcp-invoke-v2";

/// Signed-envelope length: `u64` timestamp + `u64` nonce + 64-byte signature.
const ENVELOPE_LEN: usize = 8 + 8 + 64;

/// Hard cap on the replay-nonce cache. Only leaf-signed invokes ever reach the
/// cache (the signature is checked first), so this bounds memory against a
/// *compromised leaf* flooding distinct nonces — not an unauthenticated peer.
const MAX_NONCES: usize = 100_000;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Why a delegated invoke was rejected. All map to a single wire error code;
/// the `Display` is log / diagnostic detail (it never carries key material).
#[derive(Debug)]
pub enum DelegationReject {
    /// The `net-delegation` header wasn't a decodable chain.
    MalformedChain,
    /// The `net-delegation-sig` envelope was the wrong length.
    MalformedEnvelope,
    /// The signature timestamp was outside `now ± window`.
    TimestampOutOfWindow,
    /// The signature didn't verify against the chain's leaf.
    BadSignature,
    /// This nonce was already seen (replay), or the nonce cache is saturated.
    Replay,
    /// The chain itself failed to verify (root anchor / revocation / validity /
    /// continuity / scope); carries the underlying token-error kind.
    Chain(String),
    /// A revocation store is configured but has never loaded successfully
    /// (unreadable or corrupt since the gate was built), so the gate has no
    /// revocation floors to check against and admits nothing delegated until
    /// it does. Carries the load error.
    RevocationUnavailable(String),
}

impl std::fmt::Display for DelegationReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MalformedChain => write!(f, "malformed delegation chain"),
            Self::MalformedEnvelope => write!(f, "malformed delegation signature envelope"),
            Self::TimestampOutOfWindow => {
                write!(
                    f,
                    "delegation signature timestamp outside the accepted window"
                )
            }
            Self::BadSignature => {
                write!(
                    f,
                    "delegation signature does not verify against the chain leaf"
                )
            }
            Self::Replay => write!(f, "delegation nonce already seen (replay)"),
            Self::Chain(k) => write!(f, "delegation chain does not verify: {k}"),
            // This text is returned to the remote caller (the wire error's
            // message), so it must not carry the load error: that names the
            // provider's local store path and filesystem / parser details.
            // The detail is logged locally where the load fails, and stays
            // available in the variant's payload.
            Self::RevocationUnavailable(_) => write!(
                f,
                "the provider's revocation store has not loaded yet; delegated invokes are refused"
            ),
        }
    }
}
impl std::error::Error for DelegationReject {}

/// An admitted delegated invoke — handed to the audit sink so a provider can
/// record *which* delegated agent (`leaf`) invoked under *which* `root`.
#[derive(Debug, Clone)]
pub struct DelegationAudit {
    /// The wrapped tool that was invoked.
    pub tool: String,
    /// The terminal (leaf) agent identity the chain attributes to — the
    /// gateway, or a subagent.
    pub leaf: EntityId,
    /// The user-root the chain is anchored at (the provider's configured owner).
    pub root: EntityId,
}

/// Sink invoked once per **admitted** delegated invoke (log / audit-chain).
pub type AuditSink = Arc<dyn Fn(&DelegationAudit) + Send + Sync>;

/// Verifies delegated invokes for one provider: the owner root it trusts, a
/// shared revocation registry, clock tolerances, and a replay-nonce cache.
pub struct DelegationGate {
    owner_root: EntityId,
    revocation: Arc<RevocationRegistry>,
    /// Clock-skew tolerance for the CHAIN's token time bounds.
    skew_secs: u64,
    /// Half-width of the accepted window for the per-invoke signature
    /// timestamp (reject if `|now - ts| > window`).
    window_secs: u64,
    /// `(leaf entity-id, nonce) → expiry-secs`. Keyed by leaf so two distinct
    /// authenticated delegates can't collide on nonce values (relevant on the
    /// `getrandom`-failure seed fallback, where same-second signers can emit
    /// identical nonce sequences). Only authenticated invokes are recorded.
    nonces: Mutex<HashMap<([u8; 32], u64), u64>>,
    audit: Option<AuditSink>,
    /// Optional machine-shared revocation store. When set, each verify reloads
    /// its floors into `revocation` (cheap JSON read) *before* the chain check,
    /// so an operator's `RevocationStore::revoke_below` reaches a running
    /// provider without a restart. Floors are monotonic, so once a load has
    /// succeeded a later read error just keeps the last-known floors (logged).
    /// Before the first successful load there ARE no known floors — an empty
    /// registry would admit an already-revoked chain — so delegated invokes
    /// are refused until one succeeds (see `revocations_loaded`).
    revocation_store: Option<PathBuf>,
    /// Whether `revocation_store` has loaded successfully at least once. An
    /// absent store file is a successful (empty) load — the established
    /// first-run contract of [`RevocationStore::load`]; only an unreadable or
    /// corrupt file leaves this unset.
    revocations_loaded: AtomicBool,
    /// This provider's node id: the audience every admitted signature must
    /// name (DELEGATION-01).
    provider: u64,
}

impl std::fmt::Debug for DelegationGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DelegationGate")
            .field("owner_root", &self.owner_root)
            .field("provider", &format_args!("{:#x}", self.provider))
            .field("skew_secs", &self.skew_secs)
            .field("window_secs", &self.window_secs)
            .field("audit", &self.audit.is_some())
            .field("revocation_store", &self.revocation_store)
            .finish()
    }
}

impl DelegationGate {
    /// A gate anchoring at `owner_root`, honoring `revocation`, for the
    /// provider whose node id is `provider`: only invokes signed for that
    /// provider are admitted (DELEGATION-01). Defaults: 60s signature window,
    /// 5s chain skew, no audit sink.
    pub fn new(owner_root: EntityId, revocation: Arc<RevocationRegistry>, provider: u64) -> Self {
        Self {
            provider,
            owner_root,
            revocation,
            skew_secs: 5,
            window_secs: 60,
            nonces: Mutex::new(HashMap::new()),
            audit: None,
            revocation_store: None,
            revocations_loaded: AtomicBool::new(false),
        }
    }

    /// Honor a machine-shared [`RevocationStore`] at `path`: each verify reloads
    /// its floors first, so an operator's revocation of a delegated gateway
    /// reaches this running provider without a restart.
    ///
    /// **Fail-closed cold start:** until the store has loaded successfully once
    /// (a missing file counts — it is an empty store), every delegated invoke
    /// is rejected with [`DelegationReject::RevocationUnavailable`]. After that,
    /// a failed reload keeps the last-known floors.
    pub fn with_revocation_store(mut self, path: impl Into<PathBuf>) -> Self {
        self.revocation_store = Some(path.into());
        self
    }

    /// Seed the gate with a snapshot of its revocation store that the caller
    /// has already loaded (e.g. a startup preflight), so the gate starts WARM:
    /// its floors are in the registry and the store counts as loaded.
    ///
    /// Without this, the gate's first floors come from its first verify. A
    /// store that was deleted or rolled back between the preflight and that
    /// verify would then load as empty — a successful load — and the cold
    /// gate would admit a chain the preflighted store revoked. Floors only
    /// rise, so once seeded a later absent or older store cannot lower them.
    pub fn with_initial_revocations(self, store: &RevocationStore) -> Self {
        store.apply_to(&self.revocation);
        self.revocations_loaded.store(true, Ordering::Release);
        self
    }

    /// Override the per-invoke signature window (seconds).
    pub fn with_window_secs(mut self, window_secs: u64) -> Self {
        self.window_secs = window_secs;
        self
    }

    /// Override the chain time-bound clock-skew tolerance (seconds).
    pub fn with_skew_secs(mut self, skew_secs: u64) -> Self {
        self.skew_secs = skew_secs;
        self
    }

    /// Install an audit sink invoked once per **admitted** delegated invoke.
    pub fn with_audit(mut self, audit: AuditSink) -> Self {
        self.audit = Some(audit);
        self
    }

    /// The owner root this gate anchors chains at.
    pub fn owner_root(&self) -> &EntityId {
        &self.owner_root
    }

    /// Verify a delegated invoke of `tool` with `args_body`, carrying
    /// `chain_bytes` ([`HDR_DELEGATION`]) + `sig_env` ([`HDR_DELEGATION_SIG`]).
    /// Returns the admitted leaf on success; **every** failure path returns a
    /// typed rejection (fail-closed — no path falls through to admit).
    pub fn verify(
        &self,
        tool: &str,
        args_body: &[u8],
        chain_bytes: &[u8],
        sig_env: &[u8],
    ) -> Result<EntityId, DelegationReject> {
        // [0] Parse both inputs before any crypto.
        let chain = DelegationChain::from_bytes(chain_bytes)
            .map_err(|_| DelegationReject::MalformedChain)?;
        if sig_env.len() != ENVELOPE_LEN {
            return Err(DelegationReject::MalformedEnvelope);
        }
        // Length is already checked above, so these slices are exactly 8 bytes;
        // still parse fallibly (no panic) to keep the gate strictly fail-closed.
        let ts = u64::from_le_bytes(
            sig_env[0..8]
                .try_into()
                .map_err(|_| DelegationReject::MalformedEnvelope)?,
        );
        let nonce = u64::from_le_bytes(
            sig_env[8..16]
                .try_into()
                .map_err(|_| DelegationReject::MalformedEnvelope)?,
        );
        let mut sig = [0u8; 64];
        sig.copy_from_slice(&sig_env[16..80]);

        // [1] Freshness — cheap reject of a stale / future envelope before the
        //     ed25519 verify.
        let now = now_secs();
        let low = now.saturating_sub(self.window_secs);
        let high = now.saturating_add(self.window_secs);
        if ts < low || ts > high {
            return Err(DelegationReject::TimestampOutOfWindow);
        }

        // [2] Prove the caller holds the leaf's key: verify the per-invoke
        //     signature over a request-binding challenge. This is the binding
        //     the spoofable origin can't provide.
        let leaf = chain.leaf();
        let challenge = build_challenge(self.provider, tool, args_body, ts, nonce);
        leaf.verify_bytes(&challenge, &sig)
            .map_err(|_| DelegationReject::BadSignature)?;

        // [3] The chain must root at the owner and be unrevoked / valid. Reload
        //     the machine-shared revocation floors first (if configured) so an
        //     operator's just-written revocation takes effect on this running
        //     provider. The presenter is the leaf itself (step [2] already bound
        //     the caller to the leaf), so `verify` enforces root-anchor +
        //     continuity + scope + revocation + time bounds.
        self.refresh_revocations()?;
        chain
            .verify(&leaf, &self.owner_root, &self.revocation, self.skew_secs)
            .map_err(|e| DelegationReject::Chain(format!("{e:?}")))?;

        // [4] Replay: only now, after authentication, touch the nonce cache —
        //     so an unauthenticated peer can't grow it. Keyed by the leaf, so
        //     one delegate's nonces can't false-replay another's. Check + insert
        //     atomic.
        self.check_and_record_nonce(&leaf, nonce, now)?;

        // [5] Audit the admitted leaf / root.
        if let Some(audit) = &self.audit {
            audit(&DelegationAudit {
                tool: tool.to_string(),
                leaf: leaf.clone(),
                root: self.owner_root.clone(),
            });
        }
        Ok(leaf)
    }

    /// Reload the shared revocation floors into `revocation` (monotonic).
    ///
    /// A read/parse error after a successful load keeps the last-known floors
    /// and logs. A read/parse error before ANY successful load is a rejection:
    /// the registry then holds no floors at all, and verifying against it
    /// would admit a chain the store revokes (CONSENT-03).
    fn refresh_revocations(&self) -> Result<(), DelegationReject> {
        let Some(path) = &self.revocation_store else {
            return Ok(());
        };
        match RevocationStore::load(path) {
            // Floors and revoked subjects both land in the registry,
            // which `chain.verify` consults for every link.
            Ok(store) => {
                store.apply_to(&self.revocation);
                self.revocations_loaded.store(true, Ordering::Release);
                Ok(())
            }
            Err(e) if self.revocations_loaded.load(Ordering::Acquire) => {
                eprintln!("net wrap: revocation store unreadable ({e}); keeping last-known floors");
                Ok(())
            }
            Err(e) => {
                eprintln!(
                    "net wrap: revocation store unreadable ({e}) and never loaded; \
                     refusing delegated invokes until it loads"
                );
                Err(DelegationReject::RevocationUnavailable(e.to_string()))
            }
        }
    }

    fn check_and_record_nonce(
        &self,
        leaf: &EntityId,
        nonce: u64,
        now: u64,
    ) -> Result<(), DelegationReject> {
        // Retain past the last instant the envelope can still pass the freshness
        // window. An accepted `ts` is at most `now + window` (max future skew), so
        // the envelope stays window-valid until wall-clock `ts + window` =
        // `now + 2*window`. The prune below is `exp > now` and the window bound is
        // inclusive, so without the `+ 1` a max-future-skew envelope could be
        // pruned on the exact tick it is still acceptable — a 1s replay seam. The
        // extra second closes it (over-retaining a nonce is harmless).
        let expiry = now
            .saturating_add(self.window_secs.saturating_mul(2))
            .saturating_add(1);
        let mut leaf_key = [0u8; 32];
        leaf_key.copy_from_slice(leaf.as_bytes());
        let key = (leaf_key, nonce);
        let mut cache = self.nonces.lock();
        // Prune expired first so the cap reflects live entries.
        cache.retain(|_, &mut exp| exp > now);
        if cache.contains_key(&key) {
            return Err(DelegationReject::Replay);
        }
        if cache.len() >= MAX_NONCES {
            // Fail closed rather than grow unbounded. A legitimate leaf never
            // hits this; only a flood would, and dropping it is the safe move.
            return Err(DelegationReject::Replay);
        }
        cache.insert(key, expiry);
        Ok(())
    }
}

/// Build the canonical, domain-separated, length-prefixed challenge the leaf
/// signs and the gate reconstructs. Length prefixes make the framing
/// unambiguous — no field-boundary confusion between `tool` and `args`.
///
/// `provider` is the node id of the provider the invoke is for: the gate
/// reconstructs it from its own node id, so a signature made for one provider
/// verifies nowhere else (DELEGATION-01).
pub fn build_challenge(
    provider: u64,
    tool: &str,
    args_body: &[u8],
    ts: u64,
    nonce: u64,
) -> Vec<u8> {
    let mut msg =
        Vec::with_capacity(CHALLENGE_DOMAIN.len() + 8 + 4 + tool.len() + 4 + args_body.len() + 16);
    msg.extend_from_slice(CHALLENGE_DOMAIN);
    msg.extend_from_slice(&provider.to_le_bytes());
    msg.extend_from_slice(&(tool.len() as u32).to_le_bytes());
    msg.extend_from_slice(tool.as_bytes());
    msg.extend_from_slice(&(args_body.len() as u32).to_le_bytes());
    msg.extend_from_slice(args_body);
    msg.extend_from_slice(&ts.to_le_bytes());
    msg.extend_from_slice(&nonce.to_le_bytes());
    msg
}

/// Assemble the signed-envelope bytes (the [`HDR_DELEGATION_SIG`] value) from
/// its parts: the caller signs [`build_challenge`] with the leaf key and passes
/// the 64-byte signature here. Exposed so the caller side (and tests) build the
/// exact envelope [`DelegationGate::verify`] parses.
pub fn build_envelope(ts: u64, nonce: u64, sig: &[u8; 64]) -> Vec<u8> {
    let mut env = Vec::with_capacity(ENVELOPE_LEN);
    env.extend_from_slice(&ts.to_le_bytes());
    env.extend_from_slice(&nonce.to_le_bytes());
    env.extend_from_slice(sig);
    env
}

/// Caller-side counterpart to [`DelegationGate`]: holds the leaf identity (its
/// signing key) plus the serialized chain, and mints the two request headers
/// ([`HDR_DELEGATION`] + a fresh [`HDR_DELEGATION_SIG`]) for each invoke.
///
/// A caller (the demand-side gateway) attaches [`Self::headers`] to every
/// invoke; the provider's [`DelegationGate`] verifies them. Each call mints a
/// fresh timestamp + nonce + signature, so the provider's replay guard admits
/// every distinct attempt (and a retry after a lost reply is a *new* nonce, not
/// a replay).
pub struct DelegationSigner {
    leaf: Identity,
    chain_bytes: Vec<u8>,
    /// Monotone nonce source. Seeded randomly so two signers (distinct leaves)
    /// hitting the same provider don't emit colliding nonce sequences — the
    /// provider's cache keys on the nonce value regardless of leaf.
    nonce: AtomicU64,
}

impl DelegationSigner {
    /// Build a signer from the leaf `Identity` (must own its signing key) and a
    /// serialized [`DelegationChain`] whose leaf is that identity.
    pub fn new(leaf: Identity, chain_bytes: Vec<u8>) -> Self {
        // Random seed so distinct signers don't share a nonce sequence; a
        // clock-derived fallback keeps this infallible if the RNG is
        // unavailable.
        let mut seed = [0u8; 8];
        let base = match getrandom::fill(&mut seed) {
            Ok(()) => u64::from_le_bytes(seed),
            Err(_) => now_secs().wrapping_mul(2_654_435_761),
        };
        Self {
            leaf,
            chain_bytes,
            nonce: AtomicU64::new(base),
        }
    }

    /// The `(net-delegation, net-delegation-sig)` headers for invoking `service`
    /// on the provider node `provider` with request `body`. Signs
    /// [`build_challenge`] with the leaf key over a fresh timestamp + nonce; the
    /// signature verifies only at that provider.
    pub fn headers(&self, provider: u64, service: &str, body: &[u8]) -> Vec<(String, Vec<u8>)> {
        let ts = now_secs();
        let nonce = self.nonce.fetch_add(1, Ordering::Relaxed);
        let sig = self
            .leaf
            .sign(&build_challenge(provider, service, body, ts, nonce));
        vec![
            (HDR_DELEGATION.to_string(), self.chain_bytes.clone()),
            (
                HDR_DELEGATION_SIG.to_string(),
                build_envelope(ts, nonce, &sig),
            ),
        ]
    }
}

impl std::fmt::Debug for DelegationSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DelegationSigner")
            .field("leaf", self.leaf.entity_id())
            .field("chain_len", &self.chain_bytes.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// The provider node id the test gates run as.
    const PROVIDER: u64 = 0x0A0A_0A0A;

    use net_sdk::delegation::{derive_child_seed, DEFAULT_DELEGATION_DEPTH};
    use net_sdk::Identity;

    const TOOL: &str = "github/create_issue";
    const ARGS: &[u8] = br#"{"title":"hi"}"#;

    /// Root + machine + gateway(leaf), derived exactly as a deployment would.
    fn identities() -> (Identity, Identity, Identity) {
        let root = Identity::generate();
        let seed = root.to_bytes();
        let machine = Identity::from_seed(derive_child_seed(&seed, "machine:h"));
        let gateway = Identity::from_seed(derive_child_seed(&seed, "gateway:h:hermes"));
        (root, machine, gateway)
    }

    fn chain_for(root: &Identity, machine: &Identity, leaf: &Identity) -> DelegationChain {
        DelegationChain::derive_gateway(
            root,
            machine,
            leaf.entity_id(),
            Duration::from_secs(3600),
            DEFAULT_DELEGATION_DEPTH,
        )
        .unwrap()
    }

    /// Sign a fresh envelope for (tool, args) with the leaf key at `ts`/`nonce`.
    fn envelope(leaf: &Identity, tool: &str, args: &[u8], ts: u64, nonce: u64) -> Vec<u8> {
        let sig = leaf.sign(&build_challenge(PROVIDER, tool, args, ts, nonce));
        build_envelope(ts, nonce, &sig)
    }

    fn gate(owner_root: &Identity, reg: Arc<RevocationRegistry>) -> DelegationGate {
        DelegationGate::new(owner_root.entity_id().clone(), reg, PROVIDER)
    }

    #[test]
    fn valid_delegated_invoke_admits_the_leaf() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        let leaf = g
            .verify(TOOL, ARGS, &chain, &env)
            .expect("valid invoke admits");
        assert_eq!(&leaf, gateway.entity_id());
    }

    #[test]
    fn a_chain_rooted_elsewhere_is_rejected() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        // Gate anchored at a DIFFERENT owner root.
        let stranger = Identity::generate();
        let g = gate(&stranger, Arc::new(RevocationRegistry::new()));
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::Chain(_))
        ));
    }

    #[test]
    fn a_revoked_gateway_is_rejected() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let reg = Arc::new(RevocationRegistry::new());
        let g = gate(&root, reg.clone());
        // Revoke this machine's gateway delegation.
        reg.revoke_below(machine.entity_id(), 1);
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::Chain(_))
        ));
    }

    #[test]
    fn a_stale_timestamp_is_rejected() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let g = gate(&root, Arc::new(RevocationRegistry::new())).with_window_secs(30);
        let stale = now_secs().saturating_sub(120); // well past the 30s window
        let env = envelope(&gateway, TOOL, ARGS, stale, 1);
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::TimestampOutOfWindow)
        ));
    }

    #[test]
    fn a_replayed_nonce_is_rejected() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        let ts = now_secs();
        let env = envelope(&gateway, TOOL, ARGS, ts, 7);
        assert!(
            g.verify(TOOL, ARGS, &chain, &env).is_ok(),
            "first use admits"
        );
        assert!(
            matches!(
                g.verify(TOOL, ARGS, &chain, &env),
                Err(DelegationReject::Replay)
            ),
            "replaying the same (ts, nonce, sig) is rejected"
        );
    }

    #[test]
    fn two_delegates_with_the_same_nonce_do_not_false_replay() {
        // Two distinct gateways under the same root sign the SAME (ts, nonce).
        // Keyed by leaf, neither is rejected as the other's replay — but each
        // still can't replay its OWN nonce.
        let root = Identity::generate();
        let seed = root.to_bytes();
        let machine = Identity::from_seed(derive_child_seed(&seed, "machine:h"));
        let g1 = Identity::from_seed(derive_child_seed(&seed, "gateway:h:one"));
        let g2 = Identity::from_seed(derive_child_seed(&seed, "gateway:h:two"));
        let chain1 = DelegationChain::derive_gateway(
            &root,
            &machine,
            g1.entity_id(),
            Duration::from_secs(3600),
            DEFAULT_DELEGATION_DEPTH,
        )
        .unwrap()
        .to_bytes();
        let chain2 = DelegationChain::derive_gateway(
            &root,
            &machine,
            g2.entity_id(),
            Duration::from_secs(3600),
            DEFAULT_DELEGATION_DEPTH,
        )
        .unwrap()
        .to_bytes();

        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        let ts = now_secs();
        let nonce = 42;
        assert!(g
            .verify(TOOL, ARGS, &chain1, &envelope(&g1, TOOL, ARGS, ts, nonce))
            .is_ok());
        // Same nonce, different leaf — NOT a replay of g1.
        assert!(g
            .verify(TOOL, ARGS, &chain2, &envelope(&g2, TOOL, ARGS, ts, nonce))
            .is_ok());
        // g1 replaying its own (leaf, nonce) is still rejected.
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain1, &envelope(&g1, TOOL, ARGS, ts, nonce)),
            Err(DelegationReject::Replay)
        ));
    }

    #[test]
    fn a_tampered_signature_is_rejected() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let mut env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        let last = env.len() - 1;
        env[last] ^= 0x01; // flip a signature bit
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::BadSignature)
        ));
    }

    #[test]
    fn arguments_are_bound_by_the_signature() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        // Sign over ARGS, but verify against different args → signature fails.
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        assert!(matches!(
            g.verify(TOOL, br#"{"title":"tampered"}"#, &chain, &env),
            Err(DelegationReject::BadSignature)
        ));
    }

    #[test]
    fn the_tool_name_is_bound_by_the_signature() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        assert!(matches!(
            g.verify("github/delete_repo", ARGS, &chain, &env),
            Err(DelegationReject::BadSignature)
        ));
    }

    #[test]
    fn a_non_leaf_signer_is_rejected() {
        // A member who holds the chain but NOT the leaf key can't forge the
        // per-invoke signature — this is the origin-spoofing defense.
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let impostor = Identity::generate();
        let env = envelope(&impostor, TOOL, ARGS, now_secs(), 1);
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::BadSignature)
        ));
    }

    #[test]
    fn malformed_inputs_are_rejected() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        // Garbage chain.
        assert!(matches!(
            g.verify(
                TOOL,
                ARGS,
                b"not-a-chain",
                &envelope(&gateway, TOOL, ARGS, now_secs(), 1)
            ),
            Err(DelegationReject::MalformedChain)
        ));
        // Wrong-length envelope.
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, b"short"),
            Err(DelegationReject::MalformedEnvelope)
        ));
    }

    /// SDK audit 2026-10-11: revoking a DEVICE must refuse its own bare
    /// `root → device` grant. The floor `revoke` raises is keyed on the device
    /// and only checked against each link's ISSUER (the root, here), so on its
    /// own it left the grant valid until expiry. The revoked-subject record
    /// `OperatorEnrollment::revoke` now also writes closes that.
    #[test]
    fn a_revoked_device_cannot_present_its_bare_root_grant() {
        use net_sdk::revocation::RevocationStore;

        let root = Identity::generate();
        let device = Identity::generate();
        let chain = DelegationChain::derive_device(
            &root,
            device.entity_id(),
            Duration::from_secs(3600),
            DEFAULT_DELEGATION_DEPTH,
        )
        .unwrap()
        .to_bytes();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rev.json");
        let g = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            PROVIDER,
        )
        .with_revocation_store(&path);

        let env = envelope(&device, TOOL, ARGS, now_secs(), 1);
        assert!(g.verify(TOOL, ARGS, &chain, &env).is_ok(), "admits first");

        // A floor alone is a generation rotation, not a revocation: the
        // root-issued grant still verifies (rotation must keep working).
        RevocationStore::revoke_below(&path, device.entity_id(), 1).unwrap();
        let env = envelope(&device, TOOL, ARGS, now_secs(), 2);
        assert!(g.verify(TOOL, ARGS, &chain, &env).is_ok(), "floor ≠ revoke");

        // The subject record refuses it.
        RevocationStore::revoke_subject(&path, device.entity_id()).unwrap();
        let env = envelope(&device, TOOL, ARGS, now_secs(), 3);
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::Chain(ref k)) if k == "Revoked"
        ));
    }

    /// A revoked device also cannot launder access through a link it signs
    /// itself (it chooses that link's `issuer_generation`, so its floor alone
    /// never bound it).
    #[test]
    fn a_revoked_device_cannot_delegate_onward() {
        use net_sdk::revocation::RevocationStore;

        let root = Identity::generate();
        let device = Identity::generate();
        let helper = Identity::generate();
        let chain = DelegationChain::derive_device(
            &root,
            device.entity_id(),
            Duration::from_secs(3600),
            DEFAULT_DELEGATION_DEPTH,
        )
        .unwrap()
        .extend_to_subagent(&device, helper.entity_id())
        .unwrap()
        .to_bytes();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rev.json");
        RevocationStore::revoke_subject(&path, device.entity_id()).unwrap();
        let g = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            PROVIDER,
        )
        .with_revocation_store(&path);
        let env = envelope(&helper, TOOL, ARGS, now_secs(), 1);
        assert!(g.verify(TOOL, ARGS, &chain, &env).is_err());
    }

    #[test]
    fn a_cold_gate_with_an_unloadable_store_admits_nothing_delegated() {
        // CONSENT-03: the machine's gateway delegation is revoked in the
        // store, then the store becomes corrupt and the provider restarts. A
        // fresh gate has an empty registry; verifying against it would admit
        // the revoked chain. Until the store loads once, nothing is admitted.
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rev.json");
        RevocationStore::revoke_below(&path, machine.entity_id(), 1).unwrap();
        let revoked = std::fs::read(&path).unwrap();
        std::fs::write(&path, b"{ not json").unwrap();

        let g = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            PROVIDER,
        )
        .with_revocation_store(&path);
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        assert!(
            matches!(
                g.verify(TOOL, ARGS, &chain, &env),
                Err(DelegationReject::RevocationUnavailable(_))
            ),
            "a cold gate must not verify against an empty registry",
        );

        // Once the store loads, its floor applies: the revoked chain is still
        // refused, now for the right reason.
        std::fs::write(&path, &revoked).unwrap();
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 2);
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::Chain(_))
        ));
    }

    #[test]
    fn a_gate_seeded_by_the_preflight_keeps_its_floors_if_the_store_then_disappears() {
        // `wrap` loads the store before it starts. If the file is then
        // removed before the first invoke, the gate's own first load reads
        // it as an empty store — a successful load — so an unseeded cold
        // gate would admit the revoked chain. Seeded with the preflight's
        // snapshot, the floor is already in place and only rises.
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rev.json");
        RevocationStore::revoke_below(&path, machine.entity_id(), 1).unwrap();
        let preflight = RevocationStore::load(&path).unwrap();
        std::fs::remove_file(&path).unwrap();

        let unseeded = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            PROVIDER,
        )
        .with_revocation_store(&path);
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        assert!(
            unseeded.verify(TOOL, ARGS, &chain, &env).is_ok(),
            "precondition: an unseeded cold gate reads the vanished store as empty"
        );

        let seeded = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            PROVIDER,
        )
        .with_revocation_store(&path)
        .with_initial_revocations(&preflight);
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 2);
        assert!(
            matches!(
                seeded.verify(TOOL, ARGS, &chain, &env),
                Err(DelegationReject::Chain(_))
            ),
            "the preflighted floor must still refuse the revoked chain"
        );
    }

    #[test]
    fn the_unloaded_store_rejection_does_not_tell_the_caller_the_store_path() {
        // The rejection's text is the remote caller's wire message.
        let reject = DelegationReject::RevocationUnavailable(
            "C:\\Users\\op\\AppData\\Local\\net-mesh\\revocations.json: expected value at line 1"
                .into(),
        );
        let message = reject.to_string();
        assert!(!message.contains("revocations.json"), "{message}");
        assert!(!message.contains("line 1"), "{message}");
        assert!(message.contains("not loaded"), "{message}");
    }

    #[test]
    fn a_warm_gate_keeps_last_known_floors_when_a_reload_fails() {
        // The established warm behaviour is unchanged: after one successful
        // load, an unreadable store keeps the learned floors (the revoked
        // chain stays refused) and does not stop unrevoked delegates.
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rev.json");
        let g = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            PROVIDER,
        )
        .with_revocation_store(&path);

        // A missing store is a successful, empty first load.
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        assert!(g.verify(TOOL, ARGS, &chain, &env).is_ok());

        // An unreadable store after a good load: last-known (empty) floors,
        // so the unrevoked delegate is still admitted.
        std::fs::write(&path, b"{ not json").unwrap();
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 2);
        assert!(g.verify(TOOL, ARGS, &chain, &env).is_ok());

        // Learn a revocation, then lose the store again: the floor sticks.
        std::fs::remove_file(&path).unwrap();
        RevocationStore::revoke_below(&path, machine.entity_id(), 1).unwrap();
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 3);
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::Chain(_))
        ));
        std::fs::write(&path, b"{ not json").unwrap();
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 4);
        assert!(
            matches!(
                g.verify(TOOL, ARGS, &chain, &env),
                Err(DelegationReject::Chain(_))
            ),
            "a learned floor survives a later unreadable store",
        );
    }

    #[test]
    fn a_store_revocation_propagates_to_a_running_gate() {
        // The provider side of revocation: an operator revokes a delegated
        // gateway in the machine-shared store, and the running gate rejects the
        // next invoke — no restart.
        use net_sdk::revocation::RevocationStore;

        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rev.json");

        let g = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            PROVIDER,
        )
        .with_revocation_store(&path);

        // Admits before any revocation.
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        assert!(
            g.verify(TOOL, ARGS, &chain, &env).is_ok(),
            "admits before revocation"
        );

        // An operator revokes this machine's gateway delegation in the store.
        RevocationStore::revoke_below(&path, machine.entity_id(), 1).unwrap();

        // The next invoke reloads the store and is rejected.
        let env2 = envelope(&gateway, TOOL, ARGS, now_secs(), 2);
        assert!(
            matches!(
                g.verify(TOOL, ARGS, &chain, &env2),
                Err(DelegationReject::Chain(_))
            ),
            "a store revocation must reject the next invoke",
        );
    }

    #[test]
    fn signer_headers_verify_through_the_gate() {
        // The caller-side DelegationSigner and the provider-side DelegationGate
        // are a matched pair: what the signer mints, the gate admits.
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway);
        let signer = DelegationSigner::new(gateway.clone(), chain.to_bytes());
        let g = gate(&root, Arc::new(RevocationRegistry::new()));

        let headers = signer.headers(PROVIDER, TOOL, ARGS);
        let find = |name: &str| {
            headers
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.as_slice())
                .unwrap()
        };
        let leaf = g
            .verify(TOOL, ARGS, find(HDR_DELEGATION), find(HDR_DELEGATION_SIG))
            .expect("signer output must verify");
        assert_eq!(&leaf, gateway.entity_id());

        // A second mint for the same (tool, args) is a fresh nonce → also
        // admitted (not a self-replay).
        let headers2 = signer.headers(PROVIDER, TOOL, ARGS);
        let find2 = |name: &str| {
            headers2
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.as_slice())
                .unwrap()
        };
        assert!(g
            .verify(TOOL, ARGS, find2(HDR_DELEGATION), find2(HDR_DELEGATION_SIG))
            .is_ok());
    }

    #[test]
    fn the_audit_sink_records_the_admitted_leaf() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let seen: Arc<parking_lot::Mutex<Vec<DelegationAudit>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let sink_seen = seen.clone();
        let g = gate(&root, Arc::new(RevocationRegistry::new())).with_audit(Arc::new(
            move |a: &DelegationAudit| {
                sink_seen.lock().push(a.clone());
            },
        ));
        let env = envelope(&gateway, TOOL, ARGS, now_secs(), 1);
        g.verify(TOOL, ARGS, &chain, &env).unwrap();
        let recorded = seen.lock();
        assert_eq!(recorded.len(), 1);
        assert_eq!(&recorded[0].leaf, gateway.entity_id());
        assert_eq!(&recorded[0].root, root.entity_id());
        assert_eq!(recorded[0].tool, TOOL);
    }

    // BUG_AUDIT_2026_11_14 DELEGATION-01: an invoke signed for one provider
    // is refused by every other, so a provider that received it cannot
    // forward it to a sibling exposing the same service under the same root.
    #[test]
    fn an_invoke_signed_for_another_provider_is_refused() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let ts = now_secs();
        let other_provider = PROVIDER + 1;
        let sig = gateway.sign(&build_challenge(other_provider, TOOL, ARGS, ts, 7));
        let env = build_envelope(ts, 7, &sig);
        // The provider it was signed for admits it...
        let theirs = DelegationGate::new(
            root.entity_id().clone(),
            Arc::new(RevocationRegistry::new()),
            other_provider,
        );
        assert!(theirs.verify(TOOL, ARGS, &chain, &env).is_ok());
        // ...and this one, which has never seen the nonce, does not.
        let ours = gate(&root, Arc::new(RevocationRegistry::new()));
        assert!(matches!(
            ours.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::BadSignature)
        ));
    }

    // DELEGATION-01: the v1 challenge (no provider) is not accepted.
    #[test]
    fn a_v1_envelope_is_refused() {
        let (root, machine, gateway) = identities();
        let chain = chain_for(&root, &machine, &gateway).to_bytes();
        let ts = now_secs();
        let mut v1 = Vec::new();
        v1.extend_from_slice(b"net-mcp-invoke-v1");
        v1.extend_from_slice(&(TOOL.len() as u32).to_le_bytes());
        v1.extend_from_slice(TOOL.as_bytes());
        v1.extend_from_slice(&(ARGS.len() as u32).to_le_bytes());
        v1.extend_from_slice(ARGS);
        v1.extend_from_slice(&ts.to_le_bytes());
        v1.extend_from_slice(&9u64.to_le_bytes());
        let env = build_envelope(ts, 9, &gateway.sign(&v1));
        let g = gate(&root, Arc::new(RevocationRegistry::new()));
        assert!(matches!(
            g.verify(TOOL, ARGS, &chain, &env),
            Err(DelegationReject::BadSignature)
        ));
    }
}
