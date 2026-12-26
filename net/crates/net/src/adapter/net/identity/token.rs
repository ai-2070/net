//! Permission tokens for Net authorization.
//!
//! Tokens are ed25519-signed, delegatable, and expirable. They authorize
//! an entity to perform specific actions (publish, subscribe, admin) on
//! specific channels. L2 (Channels & Authorization) enforces these at
//! subscription time, not per-packet.

use dashmap::DashMap;
use ed25519_dalek::Signature;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use super::entity::{EntityId, EntityKeypair};
use crate::adapter::net::channel::ChannelHash;

#[cfg(verus_only)]
use vstd::prelude::*;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. See `proofs/token/README.md` in the crate's directory.
#[cfg(verus_only)]
include!("../../../../proofs/token/src/token.rs");

/// Actions a token can authorize.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenScope {
    bits: u32,
}

#[cfg_attr(verus_only, verus_verify)]
impl TokenScope {
    /// No permissions.
    #[cfg_attr(verus_only, verus_spec(ensures Self::NONE.mask() == 0))]
    pub const NONE: Self = Self { bits: 0 };
    /// Publish events to a channel.
    #[cfg_attr(verus_only, verus_spec(ensures Self::PUBLISH.mask() == 1))]
    pub const PUBLISH: Self = Self { bits: 0b0001 };
    /// Subscribe to events from a channel.
    #[cfg_attr(verus_only, verus_spec(ensures Self::SUBSCRIBE.mask() == 2))]
    pub const SUBSCRIBE: Self = Self { bits: 0b0010 };
    /// Administrative access (create/delete channels, manage tokens).
    #[cfg_attr(verus_only, verus_spec(ensures Self::ADMIN.mask() == 4))]
    pub const ADMIN: Self = Self { bits: 0b0100 };
    /// Can delegate this token to other entities.
    #[cfg_attr(verus_only, verus_spec(ensures Self::DELEGATE.mask() == 8))]
    pub const DELEGATE: Self = Self { bits: 0b1000 };
    /// Wildcard over channels: authorizes the token's actions on *every*
    /// channel, regardless of the token's `channel_hash` field. Must be
    /// set explicitly by the issuer — the previous "`channel_hash == 0`
    /// means wildcard" overload is no longer honored, so a legitimate
    /// channel whose xxh3-truncated [`ChannelHash`] happens to hash to 0
    /// cannot accidentally be authorized as a universal grant.
    #[cfg_attr(verus_only, verus_spec(ensures Self::WILDCARD.mask() == 16))]
    pub const WILDCARD: Self = Self { bits: 0b1_0000 };
    /// Full access (all actions on a single channel). Does NOT include
    /// [`Self::WILDCARD`] — callers that want cross-channel access
    /// must opt in explicitly.
    #[cfg_attr(verus_only, verus_spec(ensures Self::ALL.mask() == 15))]
    pub const ALL: Self = Self { bits: 0b1111 };

    /// Create a scope from raw bits.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r.mask() == bits))]
    pub const fn from_bits(bits: u32) -> Self {
        Self { bits }
    }

    /// Get the raw bits.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.mask()))]
    pub const fn bits(self) -> u32 {
        self.bits
    }

    /// Check if this scope includes another.
    ///
    /// A scope never "contains" `NONE`: the bit-mask identity
    /// `(self.bits & 0) == 0` would otherwise return true for every
    /// token, so a caller that builds `action: TokenScope` from
    /// external input — e.g. a wire `u32` masked into a smaller
    /// subset — that happens to mask to `NONE` would receive a
    /// blanket `true` against any token. Short-circuit `NONE` so the
    /// caller's "do they have permission X" question rejects the
    /// no-op action.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r == has(self.mask(), other.mask())))]
    pub const fn contains(self, other: Self) -> bool {
        if other.bits == 0 {
            return false;
        }
        (self.bits & other.bits) == other.bits
    }

    /// Restrict this scope to only include permissions in `other`.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r.mask() == self.mask() & other.mask()))]
    pub const fn intersect(self, other: Self) -> Self {
        Self {
            bits: self.bits & other.bits,
        }
    }

    /// Combine with another scope.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r.mask() == self.mask() | other.mask()))]
    pub const fn union(self, other: Self) -> Self {
        Self {
            bits: self.bits | other.bits,
        }
    }

    /// Optional channel hash filter. If set, token only applies to
    /// channels matching this canonical [`ChannelHash`].
    #[cfg_attr(verus_only, verifier::external)]
    pub fn with_channel(self, channel_hash: ChannelHash) -> ScopedToken {
        ScopedToken {
            scope: self,
            channel_hash: Some(channel_hash),
        }
    }
}

/// A scope bound to an optional channel.
#[derive(Debug, Clone, Copy)]
pub struct ScopedToken {
    pub scope: TokenScope,
    pub channel_hash: Option<ChannelHash>,
}

/// A signed, delegatable permission token.
///
/// Wire format (169 bytes):
/// ```text
/// issuer:             32 bytes (EntityId)
/// subject:            32 bytes (EntityId)
/// scope:               4 bytes (u32)
/// channel_hash:        8 bytes (ChannelHash, u64; combine with WILDCARD scope for "all channels")
/// issuer_generation:   4 bytes (u32; floor below which the issuer revokes outstanding tokens)
/// not_before:          8 bytes (u64 unix timestamp)
/// not_after:           8 bytes (u64 unix timestamp)
/// delegation_depth:    1 byte  (u8)
/// nonce:               8 bytes (u64)
/// --- signed above ---
/// signature:          64 bytes (ed25519)
/// ```
///
/// `issuer_generation` is the **signing** identity's credential epoch,
/// and it participates in revocation: an issuer that wants to
/// invalidate every token it has outstanding bumps its floor in the
/// [`RevocationRegistry`], and the cache rejects any token of its whose
/// generation is below that floor.
///
/// Each token carries the generation of whoever signed *it*. A
/// delegated child does not inherit its parent's — the child's issuer
/// is the signer, so the floor consulted at verify time is the
/// signer's, and stamping an ancestor's epoch would compare it against
/// the wrong rotation history. Revocation stays transitive anyway,
/// because [`TokenChain`]'s verification checks every link against the
/// floor for that link's own issuer: revoking the root breaks the
/// root-issued link, which is the one the root actually signed.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, PartialEq, Eq)]
pub struct PermissionToken {
    /// Who issued this token.
    pub issuer: EntityId,
    /// Who this token authorizes.
    pub subject: EntityId,
    /// What actions are permitted.
    pub scope: TokenScope,
    /// Channel restriction (canonical [`ChannelHash`]; combine with
    /// [`TokenScope::WILDCARD`] for cross-channel grants).
    pub channel_hash: ChannelHash,
    /// Issuer-rotation floor. Tokens with `issuer_generation < current
    /// floor` in the [`RevocationRegistry`] are rejected by
    /// [`TokenCache::check`]; bumping the floor invalidates every
    /// outstanding token from that issuer (including delegated
    /// children, which inherit the value from their parent).
    pub issuer_generation: u32,
    /// Valid from (unix timestamp seconds).
    pub not_before: u64,
    /// Valid until (unix timestamp seconds).
    pub not_after: u64,
    /// How many times this token can be re-delegated.
    pub delegation_depth: u8,
    /// Unique nonce for revocation.
    pub nonce: u64,
    /// Ed25519 signature over all preceding fields.
    pub signature: [u8; 64],
}

impl PermissionToken {
    /// Size of the signed payload (everything before the signature).
    #[cfg_attr(verus_only, verus_verify)]
    const SIGNED_PAYLOAD_SIZE: usize = 32 + 32 + 4 + 8 + 4 + 8 + 8 + 1 + 8; // 105 bytes

    /// Total serialized size.
    pub const WIRE_SIZE: usize = Self::SIGNED_PAYLOAD_SIZE + 64; // 169 bytes

    /// Issue a new token.
    ///
    /// `duration_secs` is clamped: a value that would overflow
    /// `now + duration_secs` saturates `not_after` at `u64::MAX`,
    /// producing a functionally-never-expiring token rather than
    /// wrapping the timestamp or panicking. Callers who want to
    /// reject pathological TTLs should range-check at the SDK
    /// layer.
    ///
    /// **Panics** if `issuer_keypair` is public-only (the migration-
    /// source path zeroizes its keypair after `ActivateAck`, leaving
    /// such a keypair). FFI callers and any path that may receive a
    /// public-only keypair must use [`Self::try_issue`] instead;
    /// `issue` is preserved as a convenience wrapper for callers
    /// (notably tests) that own a freshly-generated keypair and
    /// know it has its signing half.
    pub fn issue(
        issuer_keypair: &EntityKeypair,
        subject: EntityId,
        scope: TokenScope,
        channel_hash: ChannelHash,
        duration_secs: u64,
        delegation_depth: u8,
    ) -> Self {
        // Match each `try_issue` failure to a precise panic message.
        // A blanket `.expect("...public-only keypair...")` would
        // mis-blame any future variant (today: `ZeroTtl`) on the
        // ReadOnly path, leading whoever sees the panic to start
        // chasing a key-loading bug for what is actually a
        // `duration_secs == 0` callsite.
        match Self::try_issue(
            issuer_keypair,
            subject,
            scope,
            channel_hash,
            duration_secs,
            delegation_depth,
        ) {
            Ok(token) => token,
            Err(TokenError::ReadOnly) => {
                panic!("PermissionToken::issue called with a public-only keypair — use try_issue")
            }
            Err(TokenError::ZeroTtl) => {
                panic!("PermissionToken::issue called with duration_secs == 0 — use try_issue")
            }
            Err(TokenError::TtlTooLong) => {
                panic!(
                    "PermissionToken::issue called with duration_secs > MAX_TOKEN_TTL_SECS \
                     ({MAX_TOKEN_TTL_SECS}s) — use try_issue"
                )
            }
            Err(e) => panic!("PermissionToken::issue failed: {e:?} — use try_issue"),
        }
    }

    /// Fallible counterpart to [`Self::issue`]: returns
    /// [`TokenError::ReadOnly`] when the issuer keypair lacks its
    /// signing half (post-migration / public-only keypair) instead
    /// of panicking. The FFI bindings route through this function
    /// so a panic doesn't unwind across `extern "C"` into
    /// C/Go-cgo/NAPI/PyO3 callers — undefined behaviour.
    ///
    /// **Legacy generation-zero convenience path.**
    ///
    /// Equivalent to [`Self::try_issue_with_generation`] at generation
    /// `0`. Kept for compatibility and for callers that genuinely have
    /// no rotation story; anything that maintains issuer state should
    /// name its generation explicitly, because a token minted here is
    /// permanently unrevocable-by-rotation — floor 1 kills it along
    /// with every other generation-zero token that issuer ever signed.
    pub fn try_issue(
        issuer_keypair: &EntityKeypair,
        subject: EntityId,
        scope: TokenScope,
        channel_hash: ChannelHash,
        duration_secs: u64,
        delegation_depth: u8,
    ) -> Result<Self, TokenError> {
        Self::try_issue_with_generation(
            issuer_keypair,
            0,
            subject,
            scope,
            channel_hash,
            duration_secs,
            delegation_depth,
        )
    }

    /// Issue a token bound to a specific issuer generation.
    ///
    /// `issuer_generation` is the signing identity's current credential
    /// epoch — the issuer's own durable state, not a verifier's floor.
    /// A verifier rejects the token once its `RevocationRegistry` floor
    /// for this issuer exceeds `issuer_generation`, so bumping the
    /// floor to `N + 1` retires every token this issuer signed at `N`
    /// and below in one step, without a per-token revocation list.
    ///
    /// Core never infers this value. Deriving it from a floor would
    /// mean one verifier's opinion decided what an issuer had signed,
    /// and a verifier that had not yet heard about a rotation would
    /// silently mint at a stale epoch. The caller — operator, vault, or
    /// SDK `Identity` — persists it beside the signing seed and passes
    /// it in.
    ///
    /// Persist the new state *before* publishing floor `N`. The other
    /// order leaves a crashed issuer permanently unable to satisfy a
    /// floor it already announced.
    pub fn try_issue_with_generation(
        issuer_keypair: &EntityKeypair,
        issuer_generation: u32,
        subject: EntityId,
        scope: TokenScope,
        channel_hash: ChannelHash,
        duration_secs: u64,
        delegation_depth: u8,
    ) -> Result<Self, TokenError> {
        // A TTL of 0 produces a token with
        // `not_after == not_before`. The signature verifies but
        // `is_valid()` rejects it as `Expired` immediately
        // (`is_valid` uses strict `now >= not_after`, so a token
        // with `not_after == now` is born expired). The caller
        // mints something unusable with no diagnostic. Reject at
        // issue time so the bug surfaces as a typed error rather
        // than a silent "every check fails on the receiver".
        if duration_secs == 0 {
            return Err(TokenError::ZeroTtl);
        }
        // Reject TTLs past the hard ceiling. An unbounded TTL (up to
        // `u64::MAX`) saturates `not_after` into a never-expiring
        // token that can only be retired via the advisory revocation
        // floor — see [`MAX_TOKEN_TTL_SECS`]. Reject at issue time so
        // the misuse surfaces as a typed error instead of an
        // effectively immortal credential.
        if duration_secs > MAX_TOKEN_TTL_SECS {
            return Err(TokenError::TtlTooLong);
        }
        let now = current_timestamp();
        let nonce = fresh_nonce();

        let mut token = Self {
            issuer: issuer_keypair.entity_id().clone(),
            subject,
            scope,
            channel_hash,
            issuer_generation,
            not_before: now,
            not_after: now.saturating_add(duration_secs),
            delegation_depth,
            nonce,
            signature: [0u8; 64],
        };

        let payload = token.signed_payload();
        // Use `try_sign` to surface a public-only keypair as
        // `TokenError::ReadOnly` instead of panicking.
        let sig = issuer_keypair
            .try_sign(&payload)
            .map_err(|_| TokenError::ReadOnly)?;
        token.signature = sig.to_bytes();
        Ok(token)
    }

    /// Verify the token's signature against the issuer's public key.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok <==> self.signed(),
    ))]
    pub fn verify(&self) -> Result<(), TokenError> {
        let payload = self.signed_payload();
        let sig = Signature::from_bytes(&self.signature);
        self.issuer
            .verify(&payload, &sig)
            .map_err(|_e| TokenError::InvalidSignature)
    }

    /// Check if the token is currently valid (signature + time bounds).
    ///
    /// Both bounds are **inclusive-expiry**: the token is live while
    /// `not_before <= now < not_after`. At `now == not_after` the
    /// token is already expired. The cache sweep
    /// (`TokenCache::evict_expired`) has always used this convention
    /// (`retain(|t| t.not_after > now)` drops boundary entries);
    /// the earlier `is_valid` / `is_expired` wording accidentally
    /// treated `not_after` as the last valid second, giving every
    /// token a one-second bonus over what the sweep believed.
    /// Aligning everything on strict "< not_after" removes the
    /// off-by-one and makes the token lifetime exactly
    /// `duration_secs` seconds as `issue()` promises.
    ///
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> self.signed() && self.was_live(0),
    ))]
    pub fn is_valid(&self) -> Result<(), TokenError> {
        self.is_valid_with_skew(0)
    }

    /// Same as [`Self::is_valid`] but applies `skew_secs` of clock-
    /// skew tolerance to both bounds. A token is accepted while
    /// `now >= not_before - skew` AND `now < not_after + skew`.
    /// [`TokenCache::check`] uses this via the cache's configured
    /// `clock_skew_secs` (default 0); direct FFI / UI callers stick
    /// with [`Self::is_valid`].
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> self.signed() && self.was_live(skew_secs),
            r is Err ==> !self.signed() || self.was_not_live(skew_secs),
    ))]
    pub fn is_valid_with_skew(&self, skew_secs: u64) -> Result<(), TokenError> {
        self.verify()?;
        self.check_time_bounds(skew_secs)
    }

    /// Wall-clock window check with skew, **without** signature
    /// verification. Split out of [`Self::is_valid_with_skew`] so a
    /// caller that has already verified this (immutable) token's
    /// signature can re-check only the time window on a hot path —
    /// the signature can never change, but expiry must be re-evaluated
    /// against the current clock on every use.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> self.was_live(skew_secs),
            r is Err ==> self.was_not_live(skew_secs),
    ))]
    fn check_time_bounds(&self, skew_secs: u64) -> Result<(), TokenError> {
        self.check_time_bounds_at(current_timestamp(), skew_secs)
    }

    /// [`Self::check_time_bounds`] when the clock says `now`.
    ///
    /// THEOREM. For any clock value, tolerance and window: accepted if and only if
    /// `not_before - skew <= now < not_after + skew`, both computed without overflow, with the
    /// upper bound cut at `u64::MAX`, and the window is no wider than `MAX_TOKEN_TTL_SECS`. Of the
    /// reasons to refuse, too early comes before expired, and expired before too wide.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok <==> self.live_at(now, skew_secs),
            r == Err::<(), _>(TokenError::NotYetValid) <==> now < self.not_before - skew_secs,
            r == Err::<(), _>(TokenError::Expired) <==> now >= self.not_before - skew_secs
                && (now >= self.not_after + skew_secs || now == u64::MAX),
    ))]
    fn check_time_bounds_at(&self, now: u64, skew_secs: u64) -> Result<(), TokenError> {
        // Validity-WINDOW width, enforced on receipt.
        //
        // `try_issue` bounds `duration_secs` at [`MAX_TOKEN_TTL_SECS`],
        // but that bound never travelled with the token: `from_bytes`
        // reads `not_before` / `not_after` as opaque `u64`s with no
        // relational check, and verification only asked whether the
        // token is currently INSIDE its window — never how wide that
        // window is. So a compromised root, a rolled-back build, or any
        // alternate implementation could sign a century-long credential
        // and every receiver accepted it, while the constant's rustdoc
        // claimed it capped the blast radius of a leaked token. The cap
        // only meant anything for tokens this process minted for itself.
        //
        // Checked here rather than in `TokenChain::verify_inner` because
        // this is the common seam: `is_valid` → `is_valid_with_skew` →
        // here, and the presigned chain path calls this directly. A
        // check in `verify_inner` would have closed channel-auth chain
        // verification only, leaving `TokenCache::check`,
        // `get_for_action`, and the FFI/UI validity surfaces still
        // accepting an overlong remote token.
        //
        // Note `is_expired` deliberately does NOT route through here —
        // it is documented as a pure wall-clock check and stays one.
        //
        // Ordered AFTER the wall-clock bounds below, deliberately. A
        // token that is simply expired must report `Expired` whatever
        // its width — that is the specific, actionable answer, and
        // `is_valid` / `is_expired` are required to agree at the
        // `not_after` boundary. Width is the interesting question only
        // for a token that is currently live, which is exactly the one
        // this check exists to reject.
        //
        // Lower bound: accept tokens whose `not_before` is up to
        // `skew_secs` in our future. `saturating_sub` pins the
        // comparison at 0 if a token's `not_before` is smaller
        // than the tolerance (issuer set `not_before` very early
        // or used 0); without saturating, the subtraction would
        // underflow on u64.
        if now < self.not_before.saturating_sub(skew_secs) {
            return Err(TokenError::NotYetValid);
        }
        // Upper bound: reject only when wall-clock exceeds
        // `not_after + skew_secs`. `saturating_add` clamps to
        // u64::MAX (issuer-saturated TTL stays forever-valid).
        if now >= self.not_after.saturating_add(skew_secs) {
            return Err(TokenError::Expired);
        }
        // The token is live. Now bound how long it is live FOR.
        //
        // `saturating_sub`, not `checked_sub`: an inverted window
        // (`not_after < not_before`) saturates to 0 and passes here,
        // which is right. This check exists to reject windows that are
        // too WIDE; an inverted one is strictly narrower than any valid
        // window and is already handled by the wall-clock bounds above,
        // so treating it as a distinct malformation would only change
        // the error other callers see without closing anything.
        self.check_window_width()
    }

    /// The validity window's WIDTH rule alone (see [`Self::check_time_bounds`]):
    /// no wider than [`MAX_TOKEN_TTL_SECS`]. Independent of the clock, so
    /// [`TokenChain::verify_integrity`] keeps it.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok <==> self.not_after - self.not_before <= MAX_TOKEN_TTL_SECS,
            r is Err ==> r->Err_0 == TokenError::TtlTooLong,
    ))]
    fn check_window_width(&self) -> Result<(), TokenError> {
        if self.not_after.saturating_sub(self.not_before) > MAX_TOKEN_TTL_SECS {
            return Err(TokenError::TtlTooLong);
        }
        Ok(())
    }

    /// Test fixture: move this token's validity window to
    /// `[not_before, not_after)` and re-sign it with `issuer`, its real
    /// issuer, so the result is a correctly signed token for another
    /// window (an expired one, for instance). Not a production API.
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn resign_window_for_test(
        &mut self,
        issuer: &EntityKeypair,
        not_before: u64,
        not_after: u64,
    ) {
        self.not_before = not_before;
        self.not_after = not_after;
        let payload = self.signed_payload();
        self.signature = issuer.sign(&payload).to_bytes();
    }

    /// Pure time-bound check: `true` iff the host wall-clock has
    /// reached `not_after`. Deliberately **does not** touch the
    /// signature — callers wanting end-to-end validity use
    /// [`Self::is_valid`], and signature integrity alone is
    /// [`Self::verify`]. This separation matters because a
    /// tampered-but-expired token is still expired, and every
    /// binding's `token_is_expired` helper documents itself as a
    /// pure time check.
    ///
    /// Boundary: `now == not_after` ⇒ expired (matches
    /// [`Self::is_valid`] and the cache's eviction convention).
    pub fn is_expired(&self) -> bool {
        current_timestamp() >= self.not_after
    }

    /// Check if this token authorizes a specific action on a channel.
    ///
    /// Returns `true` iff the token's `scope` contains the requested
    /// `action` AND either:
    ///
    /// - the token has the [`TokenScope::WILDCARD`] bit set (authorized
    ///   on every channel regardless of `channel_hash`), OR
    /// - the token's `channel_hash` matches the supplied `channel`.
    ///
    /// The previous convention — `channel_hash == 0` meaning "wildcard,
    /// all channels" — is no longer honored. A legitimate channel
    /// whose xxh3-truncated [`ChannelHash`] hashes to 0 would otherwise
    /// accidentally turn a narrowly-scoped token into a universal
    /// grant, which an attacker able to register channel names could
    /// brute-force since xxh3 is non-cryptographic.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.allows(action, channel)))]
    pub fn authorizes(&self, action: TokenScope, channel: ChannelHash) -> bool {
        if !self.scope.contains(action) {
            return false;
        }
        if self.scope.contains(TokenScope::WILDCARD) {
            return true;
        }
        self.channel_hash == channel
    }

    /// Delegate this token to another entity with restricted scope.
    ///
    /// Returns `None` if delegation is not allowed (depth exhausted or
    /// DELEGATE not in scope).
    ///
    /// The child's `not_after` is copied from the parent verbatim,
    /// NOT derived from `parent.not_after - now`. The subtract-then-
    /// re-read-clock approach lost multiple seconds of validity
    /// when the parent was near expiry — the child's `issue()` call
    /// re-reads `current_timestamp()` and computes
    /// `now + (parent.not_after - previous_now)`, which rounds down
    /// by the wall-clock delta between the two reads. Copying
    /// `not_after` avoids the double-read and guarantees the
    /// child's lifetime is `parent.not_after - child.not_before`
    /// exactly.
    ///
    /// Legacy generation-zero convenience path: the child carries
    /// **signer generation zero**, not the parent's generation. See
    /// [`Self::delegate_with_generation`] for why inheriting was
    /// wrong, and use it whenever the signer maintains issuer state.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r matches Ok(child) ==> child.delegated_from(*self, restricted_scope) && child.subject == new_subject,
    ))]
    pub fn delegate(
        &self,
        signer: &EntityKeypair,
        new_subject: EntityId,
        restricted_scope: TokenScope,
    ) -> Result<Self, TokenError> {
        self.delegate_with_generation(signer, 0, new_subject, restricted_scope)
    }

    /// Delegate, stamping the child with the **signer's** current
    /// generation.
    ///
    /// The child is issued by `signer` — the parent token's subject —
    /// so the epoch that governs it is the signer's, and nobody
    /// else's. `issuer_generation` is checked against the floor for
    /// `token.issuer`, and this child's issuer is `signer`.
    ///
    /// This used to copy `parent.issuer_generation` into the child.
    /// That was wrong on both ends. It stamped the child with an epoch
    /// belonging to an entity that did not sign it, so the floor
    /// actually consulted at verify time — the signer's — was compared
    /// against a number that had nothing to do with the signer's
    /// rotation history. In a chain `root -> machine -> gateway`, the
    /// `machine -> gateway` link would carry root's generation while
    /// being checked against machine's floor.
    ///
    /// The transitivity it was reaching for does not need it.
    /// `TokenChain::verify_inner` already checks *every* link against
    /// the floor for that link's own issuer, so revoking root still
    /// invalidates the whole chain — through the root-issued link,
    /// which is the link root actually signed. Inheritance added
    /// nothing except a second, incorrect claim about who had rotated.
    ///
    /// Each link therefore carries its own signer's generation:
    ///
    /// ```text
    /// root    -> machine     root's generation
    /// machine -> gateway     machine's generation
    /// gateway -> subagent    gateway's generation
    /// ```
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r matches Ok(child) ==> child.delegated_from(*self, restricted_scope) && child.subject == new_subject,
    ))]
    pub fn delegate_with_generation(
        &self,
        signer: &EntityKeypair,
        signer_generation: u32,
        new_subject: EntityId,
        restricted_scope: TokenScope,
    ) -> Result<Self, TokenError> {
        // Validate the parent token first
        self.is_valid()?;

        // Check delegation is allowed
        if self.delegation_depth == 0 {
            return Err(TokenError::DelegationExhausted);
        }
        if !self.scope.contains(TokenScope::DELEGATE) {
            return Err(TokenError::DelegationNotAllowed);
        }
        // Verify the signer is the subject of this token
        if signer.entity_id().as_bytes() != self.subject.as_bytes() {
            return Err(TokenError::NotAuthorized);
        }

        // New scope is intersection of current scope and requested scope
        let new_scope = self.scope.intersect(restricted_scope);

        // Issue a child whose `not_after` matches the parent's.
        // `issue()` stamps `not_before = now`, so the child's
        // effective lifetime is `parent.not_after - now` — the
        // same quantity as before, but computed against a single
        // clock read instead of two. Avoids the near-zero-lifetime
        // bug when the parent is near expiry.
        let now = current_timestamp();
        let nonce = fresh_nonce();

        let mut child = Self {
            issuer: signer.entity_id().clone(),
            subject: new_subject,
            scope: new_scope,
            channel_hash: self.channel_hash,
            // The signer's epoch — this child's issuer is `signer`, and
            // the floor it will be checked against is the signer's.
            issuer_generation: signer_generation,
            not_before: now,
            not_after: self.not_after,
            delegation_depth: self.delegation_depth - 1,
            nonce,
            signature: [0u8; 64],
        };
        let payload = child.signed_payload();
        // Use `try_sign` so a public-only `signer` (post-migration
        // zeroize) surfaces as `TokenError::ReadOnly` instead of
        // panicking — same shape as `try_issue`.
        // The `delegate` signature already returns
        // `Result<Self, TokenError>`, so callers naturally observe
        // the new variant without an API change.
        let sig = signer
            .try_sign(&payload)
            .map_err(|_e| TokenError::ReadOnly)?;
        child.signature = sig.to_bytes();
        Ok(child)
    }

    /// Serialize the fields that are covered by the signature into
    /// a fixed-size stack buffer. The struct's signed-payload size
    /// is a compile-time constant (97 bytes), so we don't need a
    /// heap allocation per verify — the previous `Vec::with_capacity`
    /// allocated and freed bytes on every signature check, which
    /// is the hottest path on every authenticated mesh packet.
    /// Returning `[u8; SIGNED_PAYLOAD_SIZE]` keeps the layout
    /// identical to the heap version (the existing callers'
    /// `&payload` still resolves to a `&[u8]`).
    /// Materialise the canonical byte payload the signature covers
    /// (every field except the signature itself). `pub(crate)` so
    /// only in-crate mint / verify paths can construct a transcript
    /// for an arbitrary token; a `pub` surface would let any caller
    /// holding a private key produce signed bytes the API otherwise
    /// only ships via [`Self::issue`] / [`Self::try_issue`] /
    /// [`Self::delegate`]. Test harnesses and key-rotation flows
    /// stay in-crate (or use a `pub` wrapper that enforces invariants).
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == self.payload()))]
    pub(crate) fn signed_payload(&self) -> [u8; Self::SIGNED_PAYLOAD_SIZE] {
        let mut buf = [0u8; Self::SIGNED_PAYLOAD_SIZE];
        let mut off = 0;
        buf[off..off + 32].copy_from_slice(self.issuer.as_bytes());
        off += 32;
        buf[off..off + 32].copy_from_slice(self.subject.as_bytes());
        off += 32;
        buf[off..off + 4].copy_from_slice(&self.scope.bits().to_le_bytes());
        off += 4;
        // 8 bytes for channel_hash (u64) — see WIRE_SIZE comment.
        buf[off..off + 8].copy_from_slice(&self.channel_hash.to_le_bytes());
        off += 8;
        // 4 bytes for issuer_generation (revocation floor).
        buf[off..off + 4].copy_from_slice(&self.issuer_generation.to_le_bytes());
        off += 4;
        buf[off..off + 8].copy_from_slice(&self.not_before.to_le_bytes());
        off += 8;
        buf[off..off + 8].copy_from_slice(&self.not_after.to_le_bytes());
        off += 8;
        buf[off] = self.delegation_depth;
        off += 1;
        buf[off..off + 8].copy_from_slice(&self.nonce.to_le_bytes());
        #[cfg(verus_only)]
        proof! { assert(buf@ =~= self.payload()); }
        buf
    }

    /// Serialize to wire format.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(Self::WIRE_SIZE);
        buf.extend_from_slice(&self.signed_payload());
        buf.extend_from_slice(&self.signature);
        buf
    }

    /// Deserialize from wire format.
    ///
    /// Rejects buffers whose length is anything other than exactly
    /// [`Self::WIRE_SIZE`]. Previously this method only guarded the
    /// lower bound, silently accepting concatenated or trailing-
    /// garbage payloads — which weakened the wire-format contract
    /// and let malformed blobs parse as valid tokens. Callers
    /// framing tokens inside a larger message must slice to exactly
    /// `WIRE_SIZE` before calling this.
    #[expect(
        clippy::unwrap_used,
        reason = "data.len() == WIRE_SIZE checked above; fixed-offset slices into the buffer convert infallibly to fixed-size arrays"
    )]
    pub fn from_bytes(data: &[u8]) -> Result<Self, TokenError> {
        if data.len() != Self::WIRE_SIZE {
            return Err(TokenError::InvalidFormat);
        }

        // Offsets reflect channel_hash (8 bytes) at byte 68 and
        // issuer_generation (4 bytes) at byte 76.
        let issuer = EntityId::from_bytes(data[0..32].try_into().unwrap());
        let subject = EntityId::from_bytes(data[32..64].try_into().unwrap());
        let scope = TokenScope::from_bits(u32::from_le_bytes(data[64..68].try_into().unwrap()));
        let channel_hash = ChannelHash::from_le_bytes(data[68..76].try_into().unwrap());
        let issuer_generation = u32::from_le_bytes(data[76..80].try_into().unwrap());
        let not_before = u64::from_le_bytes(data[80..88].try_into().unwrap());
        let not_after = u64::from_le_bytes(data[88..96].try_into().unwrap());
        let delegation_depth = data[96];
        let nonce = u64::from_le_bytes(data[97..105].try_into().unwrap());
        let mut signature = [0u8; 64];
        signature.copy_from_slice(&data[105..169]);

        Ok(Self {
            issuer,
            subject,
            scope,
            channel_hash,
            issuer_generation,
            not_before,
            not_after,
            delegation_depth,
            nonce,
            signature,
        })
    }
}

impl std::fmt::Debug for PermissionToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PermissionToken")
            .field("issuer", &self.issuer)
            .field("subject", &self.subject)
            .field("scope", &format!("{:04b}", self.scope.bits()))
            .field("channel_hash", &format!("{:08x}", self.channel_hash))
            .field("delegation_depth", &self.delegation_depth)
            .field("nonce", &self.nonce)
            .finish()
    }
}

/// Hard cap on the number of links in a [`TokenChain`]. A chain
/// rooted at a channel owner needs only as many links as the issuer
/// chose to allow via `delegation_depth` (a `u8`), but the wire
/// decoder and the verify loop must both bound work against a hostile
/// peer that ships a maximal blob. Eight links is far past any real
/// delegation tree (owner → org → team → service is four) while
/// keeping per-subscribe verify cost — eight ed25519 verifies — to a
/// few hundred microseconds even on the slow path.
pub const MAX_CHAIN_DEPTH: usize = 8;

/// An ordered delegation chain anchored at a channel's authorizing
/// issuer.
///
/// `tokens` is **root-to-leaf**: `tokens[0]` is the root grant (its
/// `issuer` must be one of the channel's authorized roots) and
/// `tokens[last]` is the credential the presenting peer holds (its
/// `subject` must be that peer). A single-link chain is the common
/// case — a channel owner issuing directly to a subscriber, with no
/// intermediate delegation.
///
/// This is the type that closes the root-of-trust hole: the bare
/// [`PermissionToken`] / [`TokenCache::check`] path verifies a token
/// is internally self-consistent (the named issuer signed it) but
/// never that the issuer has authority over the channel, so any peer
/// could self-issue `issuer = subject = self` and pass. A `TokenChain`
/// is only honored when its root link is signed by an issuer the
/// channel config names as authoritative (see
/// `ChannelConfig::token_roots`).
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenChain {
    /// Root-to-leaf delegation links. Invariant (enforced by
    /// [`Self::verify_authorizes`], not by construction): adjacent
    /// links satisfy `child.issuer == parent.subject`, the parent
    /// carries [`TokenScope::DELEGATE`], and scope/channel/expiry only
    /// ever narrow down the chain.
    pub tokens: Vec<PermissionToken>,
}

impl TokenChain {
    /// A collision-resistant fingerprint of the chain's canonical bytes —
    /// the exact-incarnation key for conditional removal (a successor chain,
    /// even for the same channel and subject, has a different fingerprint).
    pub fn fingerprint(&self) -> [u8; 32] {
        *blake3::hash(&self.to_bytes()).as_bytes()
    }

    /// Wrap a single token as a one-link chain (no delegation). The
    /// token's `issuer` is both the root and the direct grantor; the
    /// channel config must name that issuer as a root for the chain to
    /// verify.
    pub fn single(token: PermissionToken) -> Self {
        Self {
            tokens: vec![token],
        }
    }

    /// Serialize to the wire: a `u8` link count followed by
    /// `count × PermissionToken::WIRE_SIZE` token blobs, root-first.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(1 + self.tokens.len() * PermissionToken::WIRE_SIZE);
        buf.push(self.tokens.len() as u8);
        for t in &self.tokens {
            buf.extend_from_slice(&t.to_bytes());
        }
        buf
    }

    /// Deserialize from the wire. Rejects an empty chain, a count past
    /// [`MAX_CHAIN_DEPTH`], or any length that isn't exactly
    /// `1 + count × WIRE_SIZE` (no trailing garbage, no short read).
    pub fn from_bytes(data: &[u8]) -> Result<Self, TokenError> {
        let count = *data.first().ok_or(TokenError::InvalidFormat)? as usize;
        if count == 0 || count > MAX_CHAIN_DEPTH {
            return Err(TokenError::InvalidFormat);
        }
        let expected = 1 + count * PermissionToken::WIRE_SIZE;
        if data.len() != expected {
            return Err(TokenError::InvalidFormat);
        }
        let mut tokens = Vec::with_capacity(count);
        for i in 0..count {
            let start = 1 + i * PermissionToken::WIRE_SIZE;
            tokens.push(PermissionToken::from_bytes(
                &data[start..start + PermissionToken::WIRE_SIZE],
            )?);
        }
        Ok(Self { tokens })
    }

    /// Verify the chain authorizes `action` on `channel_hash` for
    /// `presenter`, rooting at one of `roots`, with no link revoked.
    ///
    /// The checks, in order:
    /// 1. **Root anchor** — `tokens[0].issuer` is one of `roots`. This
    ///    is the property the bare-token path lacks; without it any
    ///    self-signed token passes.
    /// 2. **Leaf binding** — `tokens[last].subject == presenter`. The
    ///    presenter is the AEAD-verified handshake identity, so a peer
    ///    can't present a chain minted for someone else.
    /// 3. **Per-link validity + revocation** — every link's signature
    ///    and time bounds hold, and no link is below its issuer's
    ///    revocation floor. Because the root grant is itself a link,
    ///    `revoke_below(root, …)` invalidates `tokens[0]` and so the
    ///    whole chain — closing the "root revoke misses delegated
    ///    descendants" gap (each delegated link also revocation-checks
    ///    against its own issuer's floor).
    /// 4. **Link continuity** — for each `(parent, child)`:
    ///    `child.issuer == parent.subject` (no splicing unrelated
    ///    tokens), `parent` carries `DELEGATE`, `child.delegation_depth
    ///    < parent.delegation_depth`, and the child's validity window
    ///    nests within the parent's.
    /// 5. **Monotonic authority** — *every* link must
    ///    `authorizes(action, channel_hash)`. Chain authority is the
    ///    intersection of all links, so a leaf can never claim a scope
    ///    or channel an ancestor (including the root) didn't grant —
    ///    this is what makes delegation strictly narrowing for both
    ///    scope bits and channel binding.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                && chain_signed(self.tokens@)
                && chain_live(self.tokens@, *revocation, skew_secs),
            r is Err ==> !chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                || chain_has_bad_link(self.tokens@, Some(revocation), skew_secs),
    ))]
    pub fn verify_authorizes(
        &self,
        action: TokenScope,
        channel_hash: ChannelHash,
        presenter: &EntityId,
        roots: &[EntityId],
        revocation: &RevocationRegistry,
        skew_secs: u64,
    ) -> Result<(), TokenError> {
        self.verify_inner(
            action,
            channel_hash,
            presenter,
            roots,
            revocation,
            skew_secs,
            true,
        )
    }

    /// Same contract as [`Self::verify_authorizes`] but **skips the
    /// ed25519 signature verification** on each link, trusting a prior
    /// successful `verify_authorizes` for this exact chain. Tokens are
    /// immutable, so a signature that verified once verifies forever —
    /// nothing else about the link can change. Time bounds, revocation
    /// floors, root anchoring, leaf binding, link continuity, and scope
    /// are all still re-checked on every call, so expiry / revocation /
    /// a roots change still reject. Used on the publish fan-out hot
    /// path so a high-fanout channel doesn't pay N × up-to-8 ed25519
    /// verifies per packet for chains it already verified at subscribe.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                && chain_live(self.tokens@, *revocation, skew_secs),
            r is Err ==> !chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                || chain_has_bad_link(self.tokens@, Some(revocation), skew_secs),
    ))]
    pub fn verify_authorizes_presigned(
        &self,
        action: TokenScope,
        channel_hash: ChannelHash,
        presenter: &EntityId,
        roots: &[EntityId],
        revocation: &RevocationRegistry,
        skew_secs: u64,
    ) -> Result<(), TokenError> {
        self.verify_inner(
            action,
            channel_hash,
            presenter,
            roots,
            revocation,
            skew_secs,
            false,
        )
    }

    /// Is this chain an INTACT grant of `action` on `channel_hash` to
    /// `presenter`, anchored at one of `roots`, whatever the time now?
    ///
    /// Every check of [`Self::verify_authorizes`] except the two that depend
    /// on the present: each link's wall-clock window (its signature, width
    /// cap, scope, channel binding and nesting are all still checked) and
    /// revocation. For a chain read back from durable storage: an expired
    /// credential is still exactly the credential that was installed.
    /// Whether it may be USED is a separate question, which
    /// [`Self::verify_authorizes`] answers at every use.
    ///
    /// BUG_AUDIT_2026_11_14 ENR-01: durable enrollment state used to be
    /// decoded with the present-validity check, so a membership whose
    /// channel chain had expired read as Corrupt: the node could not start
    /// with it, and an offline `leave` could not open the store to erase it.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                && chain_signed(self.tokens@)
                && chain_windows_open(self.tokens@),
            r is Err ==> !chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                || chain_has_bad_link(self.tokens@, None, 0),
    ))]
    pub fn verify_integrity(
        &self,
        action: TokenScope,
        channel_hash: ChannelHash,
        presenter: &EntityId,
        roots: &[EntityId],
    ) -> Result<(), TokenError> {
        self.verify_links(action, channel_hash, presenter, roots, None, 0, true)
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                && (check_signatures ==> chain_signed(self.tokens@))
                && chain_live(self.tokens@, *revocation, skew_secs),
            r is Err ==> !chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                || chain_has_bad_link(self.tokens@, Some(revocation), skew_secs),
    ))]
    fn verify_inner(
        &self,
        action: TokenScope,
        channel_hash: ChannelHash,
        presenter: &EntityId,
        roots: &[EntityId],
        revocation: &RevocationRegistry,
        skew_secs: u64,
        check_signatures: bool,
    ) -> Result<(), TokenError> {
        self.verify_links(
            action,
            channel_hash,
            presenter,
            roots,
            Some(revocation),
            skew_secs,
            check_signatures,
        )
    }

    /// The shared chain walk. `revocation: None` means an integrity check
    /// ([`Self::verify_integrity`]): no wall-clock window and no revocation,
    /// everything else unchanged.
    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> chain_grants(self.tokens@, action, channel_hash, *presenter, roots@),
            r is Ok && (check_signatures || revocation is None) ==> chain_signed(self.tokens@),
            r is Ok ==> match revocation {
                Some(revocation) => chain_live(self.tokens@, *revocation, skew_secs),
                None => chain_windows_open(self.tokens@),
            },
            r is Err ==> !chain_grants(self.tokens@, action, channel_hash, *presenter, roots@)
                || chain_has_bad_link(self.tokens@, revocation, skew_secs),
    ))]
    fn verify_links(
        &self,
        action: TokenScope,
        channel_hash: ChannelHash,
        presenter: &EntityId,
        roots: &[EntityId],
        revocation: Option<&RevocationRegistry>,
        skew_secs: u64,
        check_signatures: bool,
    ) -> Result<(), TokenError> {
        let first = self.tokens.first().ok_or(TokenError::InvalidFormat)?;
        let last = self.tokens.last().ok_or(TokenError::InvalidFormat)?;

        // 1. Root anchor.
        if !roots.iter().any(
            #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (*r == first.issuer)))]
            |r| r.as_bytes() == first.issuer.as_bytes(),
        ) {
            return Err(TokenError::NotAuthorized);
        }

        // 2. Leaf bound to the presenting peer.
        if last.subject.as_bytes() != presenter.as_bytes() {
            return Err(TokenError::NotAuthorized);
        }

        // 3 + 5. Per-link validity, revocation, and monotonic
        // authority. Done in one pass over every link.
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                forall|i: int| 0 <= i < it.index@ ==> (#[trigger] self.tokens@[i]).allows(action, channel_hash),
                check_signatures || revocation is None ==> forall|i: int| 0 <= i < it.index@ ==> (#[trigger] self.tokens@[i]).signed(),
                forall|i: int| 0 <= i < it.index@ ==> match revocation {
                    Some(revocation) => (#[trigger] self.tokens@[i]).was_live(skew_secs) && self.tokens@[i].was_not_revoked(*revocation),
                    None => self.tokens@[i].window_open(),
                },
        ))]
        for t in &self.tokens {
            // Signature (unless already verified for this immutable
            // chain) + time bounds.
            match revocation {
                Some(revocation) => {
                    if check_signatures {
                        t.is_valid_with_skew(skew_secs)?;
                    } else {
                        t.check_time_bounds(skew_secs)?;
                    }
                    // Revocation floor (root link catches root revocation).
                    if revocation.is_revoked(t) {
                        return Err(TokenError::Revoked);
                    }
                }
                None => {
                    // Integrity only: the signature and the width rule,
                    // whatever the time now. An empty or inverted window
                    // (`not_after <= not_before`) was never valid at any
                    // time, so unlike an expired one it is not "the
                    // credential that was installed": refuse it. This
                    // check is needed because `check_window_width`
                    // saturates and passes such a window. (The clock path
                    // is different: with skew `s`, its wall-clock bounds
                    // still accept an empty window for up to `2 * s`
                    // around it, the same tolerance they give every
                    // window's edges; that is not changed here.)
                    t.verify()?;
                    if t.not_after <= t.not_before {
                        return Err(TokenError::InvalidFormat);
                    }
                    t.check_window_width()?;
                }
            }
            // Every link must independently authorize the action on
            // the channel — the chain grant is the intersection.
            if !t.authorizes(action, channel_hash) {
                return Err(TokenError::NotAuthorized);
            }
        }

        // 4. Link continuity between adjacent (parent, child) pairs.
        #[cfg_attr(verus_only, verus_spec(
            invariant
                1 <= i, self.tokens@.len() >= 1,
                forall|j: int| 1 <= j < i ==> (#[trigger] self.tokens@[j]).continues(self.tokens@[j - 1]),
        ))]
        for i in 1..self.tokens.len() {
            let (parent, child) = (&self.tokens[i - 1], &self.tokens[i]);
            // The child must be issued by the party the parent
            // delegated to — no splicing in an unrelated token.
            if child.issuer.as_bytes() != parent.subject.as_bytes() {
                return Err(TokenError::NotAuthorized);
            }
            // The parent must have permitted delegation at all.
            if !parent.scope.contains(TokenScope::DELEGATE) {
                return Err(TokenError::DelegationNotAllowed);
            }
            // Depth must strictly decrease so a chain can't loop or
            // outrun the issuer's delegation budget.
            if child.delegation_depth >= parent.delegation_depth {
                return Err(TokenError::NotAuthorized);
            }
            // A child must not outlive its parent. Per-link
            // `is_valid` already rejects an expired parent, but pin
            // the nesting so a long-lived child can't survive a
            // shorter-lived ancestor being dropped from a presented
            // chain.
            if child.not_before < parent.not_before || child.not_after > parent.not_after {
                return Err(TokenError::NotAuthorized);
            }
        }

        Ok(())
    }
}

/// Soft cap on the number of `(subject, channel_hash)` slots in a
/// [`TokenCache`]. Set well above any realistic deployment (a node
/// with 65 K distinct subject-channel pairs is itself an outlier)
/// while bounding the memory cost of a peer-driven flood (BUG
/// #146): pre-cap, `insert`/`insert_unchecked` admitted unlimited
/// novel keys and a peer issuing or replaying signed tokens grew
/// the cache linearly in `(subject × channel)` cardinality.
/// Existing entries always refresh; only NEW slot keys are
/// rejected at the cap, and only once the slots of expired tokens
/// have been reclaimed.
pub const MAX_TOKEN_SLOTS: usize = 65_536;

/// Soft cap on the number of distinct-scope tokens stored within a
/// single `(subject, channel_hash)` slot. `TokenScope` is a u32
/// bitfield, so up to 2^32 distinct values are theoretically
/// possible — in practice issuers compose from a small set of
/// {PUBLISH, SUBSCRIBE, ADMIN, DELEGATE, WILDCARD}, so 32 is far
/// past real usage while bounding within-slot growth.
pub const MAX_TOKENS_PER_SLOT: usize = 32;

/// Recommended default clock-skew tolerance for [`TokenCache`]
/// (production deployments).
///
/// Apply this via [`TokenCache::with_clock_skew`] when a node may
/// observe wall-clock drift against the rest of the mesh — typical
/// NTP-synced fleets stay within seconds, but containerized edge
/// deployments routinely drift tens of seconds and would otherwise
/// reject freshly-issued tokens or honour tokens others treat as
/// expired. The constant is recommended-not-default because
/// `TokenCache::new` defaults to **strict** (skew = 0) to preserve
/// the existing-deployment expiry contract; operators opt in by
/// constructing `TokenCache::with_clock_skew(TOKEN_CLOCK_SKEW_SECS_RECOMMENDED)`.
///
/// The tolerance applies only through [`TokenCache::check`].
/// [`PermissionToken::is_valid`] and [`PermissionToken::is_expired`]
/// remain strict wall-clock checks for FFI / UI callers.
pub const TOKEN_CLOCK_SKEW_SECS_RECOMMENDED: u64 = 60;

/// Hard upper bound on a freshly-issued token's TTL (1 year).
///
/// Enforced in **both** directions:
///
/// - `try_issue` rejects any `duration_secs` above this with
///   [`TokenError::TtlTooLong`];
/// - `check_time_bounds` — the common seam behind
///   [`PermissionToken::is_valid`], [`PermissionToken::is_valid_with_skew`],
///   [`TokenCache::check`], [`TokenCache::get_for_action`], and both
///   [`TokenChain`] verify paths — rejects any *live* token whose
///   `not_after - not_before` exceeds it, whoever minted it.
///
/// The receive-side half is the load-bearing one. Issuance-only
/// enforcement never travelled with the token: `from_bytes` reads the
/// timestamps as opaque `u64`s, and verification only asked whether a
/// token was currently inside its window, never how wide that window
/// was. A compromised root, a rolled-back build, or any alternate
/// implementation could therefore sign a century-long credential that
/// every receiver honoured — so the cap meant nothing for exactly the
/// tokens it was supposed to bound.
///
/// Without a cap a caller could mint a token with
/// `duration_secs == u64::MAX`, whose `not_after` saturates and never
/// expires — and since revocation is only the advisory per-issuer
/// `RevocationRegistry` floor, a leaked never-expiring credential is
/// effectively impossible to retire on a node that hasn't learned to
/// bump the floor. Bounding the window forces long-lived grants to be
/// periodically re-issued (which re-checks the issuer's signing key and
/// current policy) and caps the blast radius of any single leaked
/// token. Delegation only ever narrows expiry (`delegate` copies the
/// parent's `not_after`), so the chain stays within this bound
/// transitively.
///
/// A token that is merely *expired* still reports
/// [`TokenError::Expired`] rather than `TtlTooLong` — the wall-clock
/// bounds are evaluated first, so the more specific answer wins and
/// `is_valid` / `is_expired` continue to agree at the `not_after`
/// boundary.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_TOKEN_TTL_SECS: u64 = 365 * 24 * 60 * 60;

/// Hard upper bound on [`TokenCache`] clock-skew tolerance (5
/// minutes).
///
/// [`TokenCache::with_clock_skew`] / [`TokenCache::set_clock_skew`]
/// clamp any larger value to this. Skew widens every token's validity
/// window symmetrically — an out-of-bound skew would keep expired
/// tokens accepted for that many extra seconds across the whole cache.
/// Five minutes comfortably covers real NTP / container drift (the
/// recommended default is [`TOKEN_CLOCK_SKEW_SECS_RECOMMENDED`] = 60s)
/// while preventing a misconfiguration from turning the expiry check
/// into a rubber stamp.
pub const MAX_TOKEN_CLOCK_SKEW_SECS: u64 = 5 * 60;

/// A cached token, and whether its signature verifies.
///
/// A token's signature cannot change, so the cache decides it once per cached
/// token instead of on every lookup: 24.6 µs per publish with a cached grant
/// (perf audit 75). The time window still has to be checked against the clock
/// on every use, and is.
///
/// A token stored by [`TokenCache::insert`] was verified on the way in. One
/// stored by [`TokenCache::insert_unchecked`] is verified the first time a
/// lookup reaches it, and the answer is kept, either way.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
struct CachedToken {
    token: PermissionToken,
    signature_ok: std::sync::OnceLock<bool>,
}

#[cfg_attr(verus_only, verus_verify)]
impl CachedToken {
    #[cfg_attr(verus_only, verus_spec(r => requires token.signed(), ensures r.token == token))]
    #[cfg_attr(verus_only, verifier::external_body)]
    fn verified(token: PermissionToken) -> Self {
        Self {
            token,
            signature_ok: std::sync::OnceLock::from(true),
        }
    }

    #[cfg_attr(verus_only, verus_spec(r => ensures r.token == token))]
    #[cfg_attr(verus_only, verifier::external_body)]
    fn unverified(token: PermissionToken) -> Self {
        Self {
            token,
            signature_ok: std::sync::OnceLock::new(),
        }
    }

    /// [`PermissionToken::is_valid_with_skew`], with the signature half
    /// decided once.
    #[cfg_attr(verus_only, verus_spec(r => ensures r ==> self.token.signed() && self.token.was_live(skew_secs)))]
    fn is_valid_with_skew(&self, skew_secs: u64) -> bool {
        self.signature_verifies() && self.token.check_time_bounds(skew_secs).is_ok()
    }

    /// [`PermissionToken::verify`], decided once.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.token.signed()))]
    #[cfg_attr(verus_only, verifier::external_body)]
    fn signature_verifies(&self) -> bool {
        *self
            .signature_ok
            .get_or_init(|| self.token.verify().is_ok())
    }
}

/// Fast permission lookup cache.
///
/// Keyed by `(subject EntityId, channel_hash)`. Each slot holds a
/// **list** of tokens — previous versions kept a single token per
/// slot, which silently dropped tokens when the same subject needed
/// multiple distinct scopes on the same channel (e.g. one PUBLISH
/// token and one SUBSCRIBE token). On insert the incoming token
/// replaces any existing entry with an **identical scope bitfield**
/// so a refresh doesn't stack duplicates, but tokens with different
/// scopes coexist.
///
/// Expired entries are evicted only to make room in a full cache —
/// callers should check `is_valid()` on retrieved tokens, or call
/// [`Self::evict_expired`] on a cadence.
///
/// Capacity is bounded by [`MAX_TOKEN_SLOTS`] (slot count) and
/// [`MAX_TOKENS_PER_SLOT`] (tokens-with-distinct-scope per slot).
#[cfg_attr(verus_only, verus_verify)]
pub struct TokenCache {
    tokens: DashMap<([u8; 32], ChannelHash), Vec<CachedToken>>,
    /// Per-issuer revocation floor. A token whose
    /// `issuer_generation` is strictly below the floor stored here
    /// for its issuer is rejected by [`Self::check`]. None = the
    /// cache shares the process-wide registry it was created with;
    /// callers that want isolated revocation state (test harnesses,
    /// multiple tenants in the same process) inject their own via
    /// [`Self::with_revocation_registry`].
    revocation: Arc<RevocationRegistry>,
    /// Wall-clock skew tolerance applied when `check` evaluates a
    /// token's time bounds. Default 0 (strict). Operators whose
    /// fleet may observe clock drift opt in by constructing the
    /// cache via [`Self::with_clock_skew`] — see
    /// [`TOKEN_CLOCK_SKEW_SECS_RECOMMENDED`] for the recommended
    /// value.
    clock_skew_secs: u64,
    /// Set the first time a WILDCARD-scoped token is inserted.
    /// [`Self::check`] consults this before falling through to
    /// the wildcard slot — caches that never receive a wildcard
    /// (the common case for most subjects) skip the second
    /// `tokens.get` entirely on every miss. Monotonic: never
    /// cleared; a wildcard later evicted by `evict_expired` just
    /// means the fallback walks an empty slot, which is cheap.
    wildcard_inserted: AtomicBool,
    /// No cached token expires before this, so a full cache walks its
    /// slots for expired ones only when there can be some. 0 until the
    /// first walk.
    earliest_expiry: AtomicU64,
    /// Presented chains whose signatures are known to verify.
    verified_chains: parking_lot::Mutex<VerifiedChains>,
}

/// The fingerprints of chains whose signatures all verified: those seen
/// lately and, until there are too many, those before them.
///
/// A signature over given bytes cannot stop verifying, so an entry is never
/// wrong, whatever happens to the token: that it is in here says nothing about
/// expiry, revocation, roots or whose it is.
#[derive(Default)]
struct VerifiedChains {
    recent: HashSet<[u8; 32]>,
    older: HashSet<[u8; 32]>,
}

/// Entries in each half of [`VerifiedChains`], 32 bytes each.
const VERIFIED_CHAINS: usize = 8_192;

impl VerifiedChains {
    fn insert(&mut self, fingerprint: [u8; 32]) {
        if self.recent.len() >= VERIFIED_CHAINS {
            self.older = std::mem::take(&mut self.recent);
        }
        self.recent.insert(fingerprint);
    }

    /// Whether it is in here. One about to be forgotten is kept.
    fn contains(&mut self, fingerprint: &[u8; 32]) -> bool {
        if self.recent.contains(fingerprint) {
            return true;
        }
        let known = self.older.contains(fingerprint);
        if known {
            self.insert(*fingerprint);
        }
        known
    }
}

/// Per-issuer revocation floor. Bumping an issuer's floor invalidates
/// every outstanding token from that issuer — including delegated
/// children — without needing to enumerate them. Issuers ship the
/// floor out-of-band alongside their public key when rotation matters.
///
/// Also holds revoked SUBJECTS: a token issued *to* a revoked entity is
/// revoked whatever its issuer's floor. A floor cannot express "this
/// device is gone" — it applies to the links an entity *signs*, so a
/// revoked device's own root-issued grant outlived it (code review
/// 2026-10-11, RUST-2).
#[derive(Debug, Default)]
pub struct RevocationRegistry {
    floors: DashMap<[u8; 32], u32>,
    subjects: DashMap<[u8; 32], ()>,
    /// Set once the first subject is revoked: keeps [`Self::is_revoked`]
    /// on the hot path a single atomic load for registries without any.
    has_subjects: AtomicBool,
}

impl RevocationRegistry {
    /// Create an empty registry (every issuer's floor is implicitly 0).
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the floor for an issuer. Tokens with
    /// `issuer_generation < generation` are rejected on the next
    /// [`TokenCache::check`]. The call is monotonic: bumping with a
    /// value <= the current floor is a no-op (prevents accidental
    /// un-revocation).
    pub fn revoke_below(&self, issuer: &EntityId, generation: u32) {
        let key = *issuer.as_bytes();
        // Use entry::and_modify + or_insert so the merge is atomic
        // against concurrent revoke_below calls on the same issuer.
        self.floors
            .entry(key)
            .and_modify(|cur| {
                if generation > *cur {
                    *cur = generation;
                }
            })
            .or_insert(generation);
    }

    /// Current floor for an issuer (0 if unset).
    #[cfg_attr(verus_only, verus_spec(f => ensures floor_read(*self, *issuer, f)))]
    #[cfg_attr(verus_only, verifier::external_body)]
    pub fn floor(&self, issuer: &EntityId) -> u32 {
        self.floors
            .get(issuer.as_bytes())
            .map(|r| *r.value())
            .unwrap_or(0)
    }

    /// Revoke `subject` outright: every token issued to it is revoked,
    /// whatever its issuer's floor. Monotonic; there is no un-revoke.
    pub fn revoke_subject(&self, subject: &EntityId) {
        self.subjects.insert(*subject.as_bytes(), ());
        self.has_subjects.store(true, AtomicOrdering::Release);
    }

    /// Whether `subject` has been revoked via [`Self::revoke_subject`].
    #[cfg_attr(verus_only, verus_spec(b => ensures subject_read(*self, *subject, b)))]
    #[cfg_attr(verus_only, verifier::external_body)]
    pub fn is_subject_revoked(&self, subject: &EntityId) -> bool {
        self.has_subjects.load(AtomicOrdering::Acquire)
            && self.subjects.contains_key(subject.as_bytes())
    }

    /// Returns true if `token` is below its issuer's floor, or was issued
    /// to a revoked subject.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures if r { token.was_revoked(*self) } else { token.was_not_revoked(*self) }))]
    pub fn is_revoked(&self, token: &PermissionToken) -> bool {
        token.issuer_generation < self.floor(&token.issuer)
            || self.is_subject_revoked(&token.subject)
    }
}

impl TokenCache {
    /// Create an empty token cache with a fresh revocation registry
    /// and strict (zero) clock-skew tolerance.
    pub fn new() -> Self {
        Self {
            tokens: DashMap::new(),
            revocation: Arc::new(RevocationRegistry::new()),
            clock_skew_secs: 0,
            wildcard_inserted: AtomicBool::new(false),
            earliest_expiry: AtomicU64::new(0),
            verified_chains: parking_lot::Mutex::default(),
        }
    }

    /// Create an empty token cache with the supplied clock-skew
    /// tolerance (in seconds) applied to every [`Self::check`]
    /// time-bound evaluation. See
    /// [`TOKEN_CLOCK_SKEW_SECS_RECOMMENDED`] for the production-
    /// recommended value. The tolerance is clamped to
    /// [`MAX_TOKEN_CLOCK_SKEW_SECS`] so a misconfiguration can't widen
    /// the validity window without bound.
    pub fn with_clock_skew(skew_secs: u64) -> Self {
        Self {
            tokens: DashMap::new(),
            revocation: Arc::new(RevocationRegistry::new()),
            clock_skew_secs: skew_secs.min(MAX_TOKEN_CLOCK_SKEW_SECS),
            wildcard_inserted: AtomicBool::new(false),
            earliest_expiry: AtomicU64::new(0),
            verified_chains: parking_lot::Mutex::default(),
        }
    }

    /// Decide `gate` for a presented `chain`. `gate` is told whether the
    /// signatures of this very chain, bit for bit, verified before, and may
    /// then leave them out ([`TokenChain::verify_authorizes_presigned`]);
    /// everything else it has to check each time. It returns whether it
    /// passed, which must mean that the signatures verified.
    pub(crate) fn check_presented(
        &self,
        chain: &TokenChain,
        gate: impl FnOnce(bool) -> bool,
    ) -> bool {
        let fingerprint = chain.fingerprint();
        let presigned = self.verified_chains.lock().contains(&fingerprint);
        let passed = gate(presigned);
        if passed && !presigned {
            self.verified_chains.lock().insert(fingerprint);
        }
        passed
    }

    /// Create an empty token cache that shares the supplied
    /// revocation registry. Use this when several caches in the
    /// same process must observe the same revocation floors (e.g.
    /// per-channel caches that all need to honour issuer-wide
    /// rotation).
    pub fn with_revocation_registry(revocation: Arc<RevocationRegistry>) -> Self {
        Self {
            tokens: DashMap::new(),
            revocation,
            clock_skew_secs: 0,
            wildcard_inserted: AtomicBool::new(false),
            earliest_expiry: AtomicU64::new(0),
            verified_chains: parking_lot::Mutex::default(),
        }
    }

    /// Set the cache's clock-skew tolerance. Tokens cleared the
    /// freshness checks in [`Self::check`] are admitted while
    /// `now >= not_before - skew` AND `now < not_after + skew`.
    /// Default is 0 (strict). The value is clamped to
    /// [`MAX_TOKEN_CLOCK_SKEW_SECS`].
    pub fn set_clock_skew(&mut self, skew_secs: u64) {
        self.clock_skew_secs = skew_secs.min(MAX_TOKEN_CLOCK_SKEW_SECS);
    }

    /// Current clock-skew tolerance (seconds).
    pub fn clock_skew_secs(&self) -> u64 {
        self.clock_skew_secs
    }

    /// Borrow the cache's revocation registry. Use this to drive
    /// floor bumps without holding a separate handle.
    pub fn revocation(&self) -> &Arc<RevocationRegistry> {
        &self.revocation
    }

    /// Insert a token into the cache after verifying its signature.
    ///
    /// Returns an error if the token's signature is invalid. This prevents
    /// self-signed or tampered tokens from being cached.
    ///
    /// Tokens with distinct scope bitfields for the same
    /// `(subject, channel_hash)` are stored side-by-side.
    /// A new token with the same scope as an existing entry
    /// **replaces** the existing one — latest-issued wins so
    /// refreshing via re-issue doesn't leak growth.
    #[cfg_attr(verus_only, verus_spec(r => ensures r is Ok ==> token.signed()))]
    pub fn insert(&self, token: PermissionToken) -> Result<(), TokenError> {
        token.verify()?;
        self.insert_cached(CachedToken::verified(token));
        Ok(())
    }

    /// Insert a token without verification (for trusted internal use).
    ///
    /// Only use this when the token is known to be valid (e.g., just issued locally).
    ///
    /// WILDCARD-scoped tokens are always stored under the dedicated
    /// wildcard slot (`channel_hash = 0`) regardless of the token's
    /// own `channel_hash` field — that slot is where `check()` looks
    /// for a cross-channel fallback. Non-wildcard tokens live in
    /// their exact `channel_hash` slot.
    ///
    /// Bounded by [`MAX_TOKEN_SLOTS`] and
    /// [`MAX_TOKENS_PER_SLOT`]. When the slot cap is hit, the slots
    /// of expired tokens are reclaimed; if every slot is live, a
    /// novel key is dropped with a warning (existing slot keys still
    /// refresh). When the within-slot cap is hit, novel scope
    /// bitfields are silently dropped (existing-scope refresh still
    /// wins).
    ///
    /// Lookups still verify the signature, once, the first time they reach
    /// the token.
    pub fn insert_unchecked(&self, token: PermissionToken) {
        self.insert_cached(CachedToken::unverified(token));
    }

    #[cfg_attr(verus_only, verus_spec(ensures true))]
    #[cfg_attr(verus_only, verifier::external_body)]
    fn insert_cached(&self, cached: CachedToken) {
        let token = &cached.token;
        let is_wildcard = token.scope.contains(TokenScope::WILDCARD);
        let slot_channel = if is_wildcard { 0 } else { token.channel_hash };
        let key = (*token.subject.as_bytes(), slot_channel);
        let not_after = token.not_after;
        if is_wildcard {
            // Latch the wildcard-present flag so `check` knows to
            // walk the wildcard slot. Once set, never cleared:
            // a subsequent eviction just means the fallback walks
            // an empty slot, which is cheap.
            self.wildcard_inserted.store(true, AtomicOrdering::Relaxed);
        }

        // Slot cap: only refuse NOVEL keys at the cap so existing
        // peers' token refreshes still work under flood pressure.
        // The cap is enforced AFTER releasing the per-shard entry
        // lock — calling `self.tokens.len()` while holding the
        // entry's write guard would deadlock on our own shard
        // (DashMap's `len` walks every shard's lock). We accept a
        // brief observable overshoot — the inserted token is valid
        // and short-lived between `insert` and `remove` — in
        // exchange for guaranteed convergence. Pre-fix, a parallel
        // `contains_key` + `len` pre-check let N callers all see
        // `len < cap` and overshoot by N, with no rollback.
        let inserted_novel_key = {
            let mut entry = self.tokens.entry(key).or_default();
            let was_empty = entry.is_empty();
            // Replace any existing token with exactly the same scope;
            // otherwise push so distinct-scope tokens coexist.
            if let Some(slot) = entry
                .iter_mut()
                .find(|t| t.token.scope == cached.token.scope)
            {
                *slot = cached;
            } else if entry.len() < MAX_TOKENS_PER_SLOT {
                // Within-slot cap: drop novel-scope tokens when the
                // slot is already at capacity. Refresh of an existing
                // scope still hits the branch above, so this only
                // fires on attempts to stack a new scope.
                entry.push(cached);
            }
            was_empty
        };

        // After the insert, so a concurrent `evict_expired` either walks
        // past this token or has its bound lowered here.
        self.earliest_expiry
            .fetch_min(not_after, AtomicOrdering::AcqRel);

        // Post-insert rollback: if we just admitted a fresh slot
        // key and the cache is now over the soft cap, make room by
        // dropping what has expired, and failing that remove the
        // slot we inserted. Concurrent racers all hit this branch
        // and converge to `len() <= MAX_TOKEN_SLOTS`.
        if inserted_novel_key && self.tokens.len() > MAX_TOKEN_SLOTS {
            let earliest = self.earliest_expiry.load(AtomicOrdering::Acquire);
            if self.is_past(earliest, current_timestamp()) {
                self.evict_expired();
            }
            if self.tokens.len() > MAX_TOKEN_SLOTS {
                self.tokens.remove(&key);
                tracing::warn!(
                    max_slots = MAX_TOKEN_SLOTS,
                    "token cache is full of live tokens; a new token was dropped"
                );
            }
        }
    }

    /// Whether a token with this `not_after` can no longer pass
    /// [`Self::check`], clock skew included.
    fn is_past(&self, not_after: u64, now: u64) -> bool {
        not_after.saturating_add(self.clock_skew_secs) <= now
    }

    /// Whether this cached token lets `subject` do `action` on the channel now:
    /// valid signature, within its time bounds (with this cache's skew), not
    /// revoked, issued to `subject`, and carrying `action` there.
    #[cfg_attr(verus_only, verus_spec(r => ensures r ==> self.may_grant(cached.token, *subject, action, channel_hash)))]
    fn grants(
        &self,
        cached: &CachedToken,
        subject: &EntityId,
        action: TokenScope,
        channel_hash: ChannelHash,
    ) -> bool {
        let t = &cached.token;
        cached.is_valid_with_skew(self.clock_skew_secs)
            && !self.revocation.is_revoked(t)
            // Defence-in-depth: cross-check the token's signed `subject`
            // field matches the lookup key. Inserts already key by
            // `token.subject.as_bytes()`, so this is strictly redundant
            // today — but a future refactor that ever inserts under a
            // derived or aliased key would silently authorize the wrong
            // entity here without this check.
            && t.subject.as_bytes() == subject.as_bytes()
            && t.authorizes(action, channel_hash)
    }

    /// Check if an entity is authorized for an action on a channel.
    ///
    /// Returns `Ok(())` if any cached token for this subject grants
    /// `action`, else an error. Walks the exact-channel slot first,
    /// then the wildcard (`channel_hash = 0`) slot. Within a slot,
    /// any valid token that authorizes the requested action wins —
    /// an expired or otherwise-invalid token in the same slot is
    /// ignored, not blocking.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok ==> exists|t: PermissionToken| #[trigger] self.may_grant(t, *subject, action, channel_hash),
    ))]
    pub fn check(
        &self,
        subject: &EntityId,
        action: TokenScope,
        channel_hash: ChannelHash,
    ) -> Result<(), TokenError> {
        // Try exact channel match first
        if let Some(slot) = self.tokens.get(&(*subject.as_bytes(), channel_hash)) {
            if slot.value().iter().any(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b ==> self.may_grant(cached.token, *subject, action, channel_hash)))]
                |cached| self.grants(cached, subject, action, channel_hash),
            ) {
                return Ok(());
            }
        }
        // Wildcard fast path: skip the second DashMap probe + iter
        // when no wildcard token has ever been inserted in this
        // cache. The common case (subject has only channel-bound
        // tokens) returns NotAuthorized without ever touching the
        // wildcard slot.
        if !self.wildcard_inserted.load(AtomicOrdering::Relaxed) {
            return Err(TokenError::NotAuthorized);
        }
        // Try wildcard (channel_hash = 0)
        if let Some(slot) = self.tokens.get(&(*subject.as_bytes(), 0)) {
            if slot.value().iter().any(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b ==> self.may_grant(cached.token, *subject, action, channel_hash)))]
                |cached| self.grants(cached, subject, action, channel_hash),
            ) {
                return Ok(());
            }
        }
        Err(TokenError::NotAuthorized)
    }

    /// Fetch any cached token for `(subject, channel_hash)`. Exact
    /// match only — the wildcard (`channel_hash = 0`) entry is a
    /// separate key. Returns the first valid token in the slot; if
    /// none are valid, returns any entry (so callers can still
    /// inspect for debugging). Callers that need a specific scope
    /// should use [`Self::check`] instead.
    pub fn get(&self, subject: &EntityId, channel_hash: ChannelHash) -> Option<PermissionToken> {
        let slot = self.tokens.get(&(*subject.as_bytes(), channel_hash))?;
        let tokens = slot.value();
        // Prefer a currently-valid token; otherwise fall back to
        // the first entry so callers like `net_identity_lookup_token`
        // can still inspect it.
        tokens
            .iter()
            .find(|t| t.is_valid_with_skew(0))
            .or_else(|| tokens.first())
            .map(|t| t.token.clone())
    }

    /// Fetch a cached token for `(subject, channel_hash)` that
    /// currently **authorizes `action`**: valid signature, within time
    /// bounds (honoring this cache's skew), not revoked, bound to
    /// `subject`, and carrying `action` on this channel.
    ///
    /// Unlike [`Self::get`] — which returns the first *valid* token of
    /// *any* scope — this filters by scope. A slot holds tokens of
    /// distinct scopes side-by-side (one `PUBLISH`, one `SUBSCRIBE`),
    /// so a caller that wraps the result in a single-link
    /// [`TokenChain`] for a specific action (e.g. the publish path)
    /// must not pick up a co-located token of the wrong scope —
    /// `get` would return it intermittently (DashMap slot order) and
    /// the chain would then fail `authorizes(action, …)` even though a
    /// correctly-scoped token is present. Honors the wildcard slot
    /// (`channel_hash = 0`) the same way [`Self::check`] does.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r matches Some(t) ==> self.may_grant(t, *subject, action, channel_hash),
    ))]
    pub fn get_for_action(
        &self,
        subject: &EntityId,
        action: TokenScope,
        channel_hash: ChannelHash,
    ) -> Option<PermissionToken> {
        if let Some(slot) = self.tokens.get(&(*subject.as_bytes(), channel_hash)) {
            if let Some(t) = slot.value().iter().find(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b ==> self.may_grant(cached.token, *subject, action, channel_hash)))]
                |cached| self.grants(cached, subject, action, channel_hash),
            ) {
                return Some(t.token.clone());
            }
        }
        // Wildcard fast path: skip the second probe when no wildcard
        // token has ever been inserted (mirrors `check`).
        if !self.wildcard_inserted.load(AtomicOrdering::Relaxed) {
            return None;
        }
        if let Some(slot) = self.tokens.get(&(*subject.as_bytes(), 0)) {
            if let Some(t) = slot.value().iter().find(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b ==> self.may_grant(cached.token, *subject, action, channel_hash)))]
                |cached| self.grants(cached, subject, action, channel_hash),
            ) {
                return Some(t.token.clone());
            }
        }
        None
    }

    /// Every cached token for `(subject, channel_hash)` that passes the
    /// same filters as [`Self::get_for_action`] — exact-channel slot
    /// first, then the wildcard slot, each in slot order.
    ///
    /// The filters here are cache-local (time, revocation, subject,
    /// scope); they say nothing about which issuer a given consumer
    /// trusts. A caller that will verify the result against a trust
    /// anchor set (the channel publish gate verifies against the
    /// channel's `token_roots`) must walk these candidates and take the
    /// first one its own verification accepts: taking only the first
    /// candidate — as `get_for_action` does — fails closed on a token
    /// from a since-rotated root even when a token from the current
    /// root sits right behind it in the same slot (CPOL-02).
    ///
    /// Returns owned clones so the caller verifies with no cache shard
    /// lock held. Bounded by [`MAX_TOKENS_PER_SLOT`] per slot.
    pub fn candidates_for_action(
        &self,
        subject: &EntityId,
        action: TokenScope,
        channel_hash: ChannelHash,
    ) -> Vec<PermissionToken> {
        let authorizes = |cached: &&CachedToken| self.grants(cached, subject, action, channel_hash);
        let mut out = Vec::new();
        if let Some(slot) = self.tokens.get(&(*subject.as_bytes(), channel_hash)) {
            out.extend(
                slot.value()
                    .iter()
                    .filter(authorizes)
                    .map(|t| t.token.clone()),
            );
        }
        // `channel_hash == 0` IS the wildcard slot; don't walk it twice.
        if channel_hash != 0 && self.wildcard_inserted.load(AtomicOrdering::Relaxed) {
            if let Some(slot) = self.tokens.get(&(*subject.as_bytes(), 0)) {
                out.extend(
                    slot.value()
                        .iter()
                        .filter(authorizes)
                        .map(|t| t.token.clone()),
                );
            }
        }
        out
    }

    /// Remove exactly `token` (same subject, channel slot and canonical
    /// bytes) if it is cached. Returns whether it was. Other tokens in the
    /// slot — a successor, or another scope — are untouched.
    pub fn evict_exact(&self, token: &PermissionToken) -> bool {
        let slot_hash = if token.scope.contains(TokenScope::WILDCARD) {
            0
        } else {
            token.channel_hash
        };
        let key = (*token.subject.as_bytes(), slot_hash);
        let wanted = token.to_bytes();
        let mut removed = false;
        if let Some(mut slot) = self.tokens.get_mut(&key) {
            let before = slot.len();
            slot.retain(|t| t.token.to_bytes() != wanted);
            removed = slot.len() != before;
        }
        self.tokens.remove_if(&key, |_, slot| slot.is_empty());
        removed
    }

    /// Remove expired tokens.
    pub fn evict_expired(&self) {
        let now = current_timestamp();
        // Raised first: an insert during the walk lowers it again.
        self.earliest_expiry
            .store(u64::MAX, AtomicOrdering::Release);
        let mut earliest = u64::MAX;
        self.tokens.retain(|_, slot| {
            slot.retain(|t| !self.is_past(t.token.not_after, now));
            for t in slot.iter() {
                earliest = earliest.min(t.token.not_after);
            }
            !slot.is_empty()
        });
        self.earliest_expiry
            .fetch_min(earliest, AtomicOrdering::AcqRel);
    }

    /// Total number of cached tokens across all slots.
    ///
    /// A slot is keyed by `(subject, channel_hash)` and can hold
    /// multiple tokens with distinct scopes (e.g. one `PUBLISH` and
    /// one `SUBSCRIBE` for the same peer-on-channel). An earlier
    /// storage change from a single `PermissionToken` per slot to
    /// a `Vec<PermissionToken>` left this method returning the
    /// slot count instead of the token count — FFI / binding
    /// metrics that surfaced "tokens cached" silently undercounted
    /// whenever a slot carried more than one scope. Sum the slot
    /// lengths so the number matches the observable cache
    /// contents.
    pub fn len(&self) -> usize {
        self.tokens.iter().map(|e| e.value().len()).sum()
    }

    /// Check if cache is empty.
    ///
    /// `evict_expired` already drops empty slots, and
    /// `insert_unchecked` never creates one, so a zero slot-count
    /// and a zero token-count coincide in practice — but checking
    /// the slot count keeps `is_empty()` O(1) instead of walking
    /// every slot.
    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }
}

impl Default for TokenCache {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for TokenCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenCache")
            .field("count", &self.tokens.len())
            .finish()
    }
}

/// Errors from token operations.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenError {
    /// Token signature is invalid.
    InvalidSignature,
    /// Token is not yet valid (before not_before).
    NotYetValid,
    /// Token has expired (after not_after).
    Expired,
    /// Delegation depth exhausted.
    DelegationExhausted,
    /// DELEGATE scope not present in token.
    DelegationNotAllowed,
    /// No valid token found for the requested action.
    NotAuthorized,
    /// A link in a presented [`TokenChain`] is at or below its
    /// issuer's revocation floor. Distinct from [`Self::NotAuthorized`]
    /// so operators can tell a revoked-credential rejection from a
    /// never-authorized one.
    Revoked,
    /// Wire format is too short or malformed.
    InvalidFormat,
    /// Issuer/signer keypair is public-only (post-migration zeroize
    /// or other read-only construction). The caller's signing
    /// operation is not possible.
    ReadOnly,
    /// `duration_secs == 0` was passed to [`PermissionToken::try_issue`].
    ///
    /// Pre-fix, a TTL of 0 produced a token with
    /// `not_after == not_before`, which every receiver immediately
    /// rejects as `Expired`. The signature verifies but every
    /// authorization check fails — silently. Reject at issue
    /// time so the caller learns about the misuse instead of
    /// minting an unusable token.
    ZeroTtl,
    /// `duration_secs` exceeded [`MAX_TOKEN_TTL_SECS`].
    ///
    /// An unbounded TTL saturates `not_after` into a token that never
    /// expires and can only be retired through the advisory revocation
    /// floor. Rejected at issue time so a leaked credential always has
    /// a bounded lifetime.
    TtlTooLong,
}

impl std::fmt::Display for TokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidSignature => write!(f, "invalid token signature"),
            Self::NotYetValid => write!(f, "token not yet valid"),
            Self::Expired => write!(f, "token expired"),
            Self::DelegationExhausted => write!(f, "delegation depth exhausted"),
            Self::DelegationNotAllowed => write!(f, "delegation not allowed by scope"),
            Self::NotAuthorized => write!(f, "not authorized"),
            Self::Revoked => write!(f, "token chain link is revoked"),
            Self::InvalidFormat => write!(f, "invalid token format"),
            Self::ReadOnly => write!(f, "signer keypair is public-only"),
            Self::ZeroTtl => write!(f, "token TTL must be > 0 seconds"),
            Self::TtlTooLong => write!(
                f,
                "token TTL exceeds the maximum of {MAX_TOKEN_TTL_SECS} seconds"
            ),
        }
    }
}

impl std::error::Error for TokenError {}

/// A random token nonce.
#[cfg_attr(verus_only, verus_spec(ensures true))]
#[cfg_attr(verus_only, verifier::external_body)]
fn fresh_nonce() -> u64 {
    // Abort on `getrandom` failure rather than
    // panic-unwinding through the FFI boundary. Token nonces
    // need uniqueness (replay-distinct re-issues), and a
    // predictable nonce + signed payload would let an attacker
    // re-mint identical-looking tokens — termination is the
    // only safe response.
    let mut nonce_bytes = [0u8; 8];
    if let Err(e) = getrandom::fill(&mut nonce_bytes) {
        eprintln!(
            "FATAL: PermissionToken nonce getrandom failure ({e:?}); aborting to avoid predictable token nonce"
        );
        std::process::abort();
    }
    u64::from_le_bytes(nonce_bytes)
}

/// Current unix timestamp in seconds.
#[cfg_attr(verus_only, verus_spec(t => ensures clock_read(t)))]
#[cfg_attr(verus_only, verifier::external_body)]
fn current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_issue_and_verify() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH
                .union(TokenScope::SUBSCRIBE)
                .union(TokenScope::WILDCARD),
            0, // channel_hash ignored for WILDCARD tokens
            3600,
            0,
        );

        assert!(token.verify().is_ok());
        assert!(token.is_valid().is_ok());
    }

    /// A TTL of 0 must surface as `TokenError::ZeroTtl`,
    /// not silently mint a born-expired token. Pre-fix, the
    /// caller got a token whose signature verified but every
    /// authorization check failed at the receiver — no diagnostic
    /// to the issuer.
    #[test]
    fn try_issue_rejects_zero_ttl() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let err = PermissionToken::try_issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            0, // ttl = 0 seconds — the bug
            0,
        )
        .unwrap_err();
        assert_eq!(err, TokenError::ZeroTtl, "expected ZeroTtl, got {:?}", err);
    }

    /// `issue` is the panicking convenience wrapper around
    /// `try_issue`. When `try_issue` rejects on a *non*-`ReadOnly`
    /// reason (today: `ZeroTtl`), the panic message must name the
    /// real cause — not the canned "called with a public-only
    /// keypair" string. Pre-fix the wrapper did
    /// `.expect("...public-only keypair...")` unconditionally, so a
    /// `duration_secs == 0` panic mis-blamed key loading and sent
    /// whoever saw the panic chasing the wrong bug.
    #[test]
    #[should_panic(expected = "duration_secs == 0")]
    fn issue_zero_ttl_panic_message_blames_ttl_not_keypair() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let _ = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            0, // the bug — must panic with a TTL-flavored message
            0,
        );
    }

    /// Companion to the above: when the *real* cause is a
    /// public-only keypair, the wrapper still panics with the
    /// long-standing `ReadOnly`-flavored message, so existing
    /// callsites that grep on it keep working.
    #[test]
    #[should_panic(expected = "public-only keypair")]
    fn issue_public_only_keypair_panic_message_blames_keypair() {
        let full = EntityKeypair::generate();
        let issuer = EntityKeypair::public_only(full.entity_id().clone());
        let subject = EntityKeypair::generate();
        let _ = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
    }

    /// TTL of 1 second is the lowest valid
    /// value; must mint a token that is `is_valid()` immediately.
    #[test]
    fn try_issue_accepts_one_second_ttl() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let token = PermissionToken::try_issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            1, // 1 second — minimum valid
            0,
        )
        .expect("ttl=1 must mint cleanly (boundary)");
        // ttl=1 must produce a non-born-expired token — a positive lifetime
        // (`not_after > not_before`) is exactly the property that distinguishes
        // it from the ttl=0 case `try_issue` rejects. Deterministic, no clock.
        assert!(token.not_after > token.not_before);
        // ...and it must validate as minted. `is_valid()` re-reads the
        // second-resolution clock, and a 1 s token's window is exactly
        // `[issue_second, issue_second+1)`; a check that races into the next
        // wall-clock second (a sub-ms slip under load) sees `now == not_after`
        // and reports expired. A 1 s skew tolerates that single boundary
        // crossing — it doesn't weaken the assertion for a real born-expired
        // token, which `try_issue` already rejected above.
        assert!(token.is_valid_with_skew(1).is_ok());
    }

    #[test]
    fn test_tampered_token() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );

        // Tamper with scope
        token.scope = TokenScope::ADMIN;
        assert!(token.verify().is_err());
    }

    #[test]
    fn test_expired_token() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        // Mint with the minimum valid TTL (1 second), then
        // backdate `not_after` to the past and re-sign — this is
        // how we test expiry semantics now that try_issue rejects
        // `duration_secs == 0` outright.
        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            1,
            0,
        );
        token.not_after = 0;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();

        assert!(token.verify().is_ok(), "signature is valid");
        // `not_after = 0` and the inclusive-expiry convention
        // (`now >= not_after`) says "expired" — `is_expired` and
        // `is_valid` must agree at the boundary.
        assert!(
            token.is_expired(),
            "backdated token must report expired under inclusive-expiry",
        );
        assert!(
            matches!(token.is_valid(), Err(TokenError::Expired)),
            "is_valid must agree with is_expired at the boundary",
        );
    }

    /// Regression for a cubic-flagged P3: `is_valid` / `is_expired`
    /// used strict `>` against `not_after`, so the boundary second
    /// (`now == not_after`) still counted as valid. The cache's
    /// `evict_expired` has always used the inclusive convention
    /// (drops at the boundary), so tokens survived one second longer
    /// in the "hot" caller-facing checks than in the sweep — a
    /// quiet mismatch that also gave every `issue(duration=N)` an
    /// effective lifetime of `N+1` seconds.
    ///
    #[test]
    fn is_valid_and_is_expired_agree_at_not_after_boundary() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        // Force the boundary deterministically — set not_after to
        // the current wall-clock second and re-sign so `is_valid`
        // still passes its signature check.
        token.not_after = current_timestamp();
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();

        assert!(
            token.is_expired(),
            "is_expired must return true at now == not_after (inclusive)",
        );
        assert!(
            matches!(token.is_valid(), Err(TokenError::Expired)),
            "is_valid must agree: Expired at now == not_after (strict)",
        );

        // And the cache eviction path must also drop it — same
        // boundary convention.
        let cache = TokenCache::new();
        cache.insert_unchecked(token);
        cache.evict_expired();
        assert_eq!(
            cache.len(),
            0,
            "evict_expired must drop a boundary token — all three code paths \
             (is_valid, is_expired, evict_expired) must agree on the boundary",
        );
    }

    /// Regression for a cubic-flagged bug that hit every FFI binding:
    /// `token_is_expired` used to call `is_valid()` and match on
    /// `Err(Expired)`, which short-circuited on signature failure.
    /// A tampered + expired token therefore returned `false` ("not
    /// expired") even though the wall-clock was past `not_after`.
    /// `is_expired()` must be a pure time check, independent of the
    /// signature.
    #[test]
    fn is_expired_ignores_signature_tampering() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        // Fresh token — not expired.
        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        assert!(!token.is_expired(), "fresh token is not expired");

        // Construct the bug scenario: backdate `not_after` into the
        // past AND flip a byte in the signature. In practice a
        // tampered packet would arrive over the wire; here we
        // mutate in place so the test doesn't depend on sleeps.
        // Both mutations land outside what `verify()` recomputes —
        // not_after is part of the signed payload, so verify() is
        // already going to fail; the point is that `is_expired()`
        // doesn't care.
        token.not_after = 0;
        token.signature[0] ^= 0xFF;

        // Signature fails (expected).
        assert!(
            token.verify().is_err(),
            "mutated payload / signature must fail verify",
        );

        // Pre-fix pattern: `matches!(is_valid(), Err(Expired))`.
        // `is_valid()` short-circuits on the signature failure and
        // returns `Err(InvalidSignature)`, so the match returns
        // false — this is exactly the bug Cubic flagged.
        assert!(
            !matches!(token.is_valid(), Err(TokenError::Expired)),
            "captures the pre-fix pattern: is_valid() short-circuits \
             on signature, never reaches the time check",
        );

        // Post-fix: `is_expired()` compares time directly and
        // reports `true` regardless of signature state.
        assert!(
            token.is_expired(),
            "is_expired() must be a pure time check, independent \
             of signature validity",
        );
    }

    #[test]
    fn test_channel_filter() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0xABCD, // specific channel
            3600,
            0,
        );

        assert!(token.authorizes(TokenScope::PUBLISH, 0xABCD));
        assert!(!token.authorizes(TokenScope::PUBLISH, 0x1234)); // wrong channel
        assert!(!token.authorizes(TokenScope::SUBSCRIBE, 0xABCD)); // wrong action
    }

    #[test]
    fn test_wildcard_channel() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        // Wildcard tokens must explicitly opt in via the WILDCARD
        // scope bit — the old "channel_hash == 0 implies wildcard"
        // overload no longer applies.
        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::WILDCARD),
            0,
            3600,
            0,
        );

        assert!(token.authorizes(TokenScope::PUBLISH, 0xABCD));
        assert!(token.authorizes(TokenScope::PUBLISH, 0x1234));
        assert!(token.authorizes(TokenScope::PUBLISH, 0));
    }

    #[test]
    fn test_regression_channel_hash_zero_is_not_wildcard() {
        // Regression (MEDIUM, BUGS.md): a token with `channel_hash = 0`
        // but no WILDCARD scope bit must NOT authorize arbitrary
        // channels. A legitimate channel whose canonical xxh3-derived
        // `ChannelHash` happens to hash to 0 would otherwise turn a
        // narrowly-scoped token into a universal grant — and since
        // xxh3 is non-cryptographic, an attacker able to register
        // names could brute-force such a collision (cheap at the
        // wire u16, but reachable at the canonical u64 too with
        // enough names).
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH, // no WILDCARD
            0,                   // channel_hash 0 — pretend some channel hashed here
            3600,
            0,
        );

        // Token authorizes channel 0 only (exact match), not other channels.
        assert!(token.authorizes(TokenScope::PUBLISH, 0));
        assert!(
            !token.authorizes(TokenScope::PUBLISH, 0xABCD),
            "channel_hash=0 without WILDCARD must not grant access to arbitrary channels"
        );
        assert!(
            !token.authorizes(TokenScope::PUBLISH, 0x1234),
            "channel_hash=0 without WILDCARD must not grant access to arbitrary channels"
        );
    }

    #[test]
    fn test_delegation() {
        let root = EntityKeypair::generate();
        let node_a = EntityKeypair::generate();
        let node_b = EntityKeypair::generate();

        // Root issues to A with delegation depth 2
        let token_a = PermissionToken::issue(
            &root,
            node_a.entity_id().clone(),
            TokenScope::ALL,
            0,
            3600,
            2,
        );
        assert!(token_a.is_valid().is_ok());

        // A delegates to B with restricted scope
        let token_b = token_a
            .delegate(
                &node_a,
                node_b.entity_id().clone(),
                TokenScope::PUBLISH.union(TokenScope::DELEGATE),
            )
            .unwrap();

        assert!(token_b.is_valid().is_ok());
        assert_eq!(token_b.delegation_depth, 1);
        assert!(token_b.authorizes(TokenScope::PUBLISH, 0));
        assert!(!token_b.authorizes(TokenScope::ADMIN, 0)); // restricted away
    }

    #[test]
    fn test_delegation_depth_exhausted() {
        let root = EntityKeypair::generate();
        let node_a = EntityKeypair::generate();
        let node_b = EntityKeypair::generate();

        let token = PermissionToken::issue(
            &root,
            node_a.entity_id().clone(),
            TokenScope::ALL,
            0,
            3600,
            0, // no delegation
        );

        let result = token.delegate(&node_a, node_b.entity_id().clone(), TokenScope::PUBLISH);
        assert_eq!(result.unwrap_err(), TokenError::DelegationExhausted);
    }

    #[test]
    fn test_delegation_wrong_signer() {
        let root = EntityKeypair::generate();
        let node_a = EntityKeypair::generate();
        let node_b = EntityKeypair::generate();
        let imposter = EntityKeypair::generate();

        let token = PermissionToken::issue(
            &root,
            node_a.entity_id().clone(),
            TokenScope::ALL,
            0,
            3600,
            1,
        );

        // Imposter tries to delegate A's token
        let result = token.delegate(&imposter, node_b.entity_id().clone(), TokenScope::PUBLISH);
        assert_eq!(result.unwrap_err(), TokenError::NotAuthorized);
    }

    #[test]
    fn test_serialization_roundtrip() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::SUBSCRIBE),
            0xBEEF,
            3600,
            3,
        );

        let bytes = token.to_bytes();
        assert_eq!(bytes.len(), PermissionToken::WIRE_SIZE);

        let parsed = PermissionToken::from_bytes(&bytes).unwrap();
        assert!(parsed.verify().is_ok());
        assert_eq!(parsed.issuer, token.issuer);
        assert_eq!(parsed.subject, token.subject);
        assert_eq!(parsed.scope.bits(), token.scope.bits());
        assert_eq!(parsed.channel_hash, 0xBEEF);
        assert_eq!(parsed.delegation_depth, 3);
        assert_eq!(parsed.nonce, token.nonce);
    }

    /// `TokenScope::contains(NONE)` must return `false` — the bit
    /// identity `(bits & 0) == 0` is unconditionally true, so any
    /// token would otherwise "contain" the no-op action. A caller
    /// that builds `action: TokenScope` from external input (e.g. a
    /// wire `u32` masked into a smaller subset) would then receive
    /// a blanket `true` against any token whenever the masked input
    /// happened to land on `NONE`.
    #[test]
    fn token_scope_does_not_contain_none() {
        // Any defined scope must NOT contain NONE.
        for s in [
            TokenScope::PUBLISH,
            TokenScope::SUBSCRIBE,
            TokenScope::ADMIN,
            TokenScope::DELEGATE,
            TokenScope::WILDCARD,
            TokenScope::ALL,
            TokenScope::PUBLISH.union(TokenScope::SUBSCRIBE),
        ] {
            assert!(
                !s.contains(TokenScope::NONE),
                "scope {:?} must not contain NONE",
                s.bits(),
            );
        }
        // Even NONE itself does not "contain" NONE — the question is
        // "do you authorize this action," and the no-op action is
        // never authorized.
        assert!(
            !TokenScope::NONE.contains(TokenScope::NONE),
            "NONE.contains(NONE) must be false (no token authorizes the no-op action)",
        );

        // Sanity: contains is still correct for non-NONE arguments.
        assert!(TokenScope::ALL.contains(TokenScope::PUBLISH));
        assert!(!TokenScope::PUBLISH.contains(TokenScope::ADMIN));
        assert!(TokenScope::PUBLISH
            .union(TokenScope::SUBSCRIBE)
            .contains(TokenScope::SUBSCRIBE));
    }

    #[test]
    fn test_token_cache() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let cache = TokenCache::new();

        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0xABCD,
            3600,
            0,
        );
        let _ = cache.insert(token);

        assert_eq!(cache.len(), 1);

        // Should find the token
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, 0xABCD)
            .is_ok());

        // Wrong channel
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, 0x1234)
            .is_err());

        // Wrong action
        assert!(cache
            .check(subject.entity_id(), TokenScope::ADMIN, 0xABCD)
            .is_err());

        // Unknown entity
        let unknown = EntityKeypair::generate();
        assert!(cache
            .check(unknown.entity_id(), TokenScope::PUBLISH, 0xABCD)
            .is_err());
    }

    /// Bumping an issuer's revocation floor invalidates every
    /// outstanding token that issuer signed. Pre-fix there was no
    /// revocation at all — a leaked parent token's children outlived
    /// any "rotate" intent on the parent's key.
    ///
    /// Chains stay covered per link, not by inheritance: see
    /// `revoking_an_ancestor_still_kills_the_chain_per_link`.
    #[test]
    fn revocation_floor_bump_invalidates_outstanding_tokens() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let cache = TokenCache::new();
        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0xABCD_EF00_AAAA_BBBB,
            3600,
            0,
        );
        // Tokens issued via try_issue default to generation 0.
        assert_eq!(token.issuer_generation, 0);
        cache.insert(token).expect("token should verify");

        // Pre-revoke: check passes.
        assert!(cache
            .check(
                subject.entity_id(),
                TokenScope::PUBLISH,
                0xABCD_EF00_AAAA_BBBB,
            )
            .is_ok());

        // Bump the floor to 1 — every outstanding gen-0 token is now
        // below the floor.
        cache.revocation().revoke_below(issuer.entity_id(), 1);

        // Same check now fails.
        assert!(cache
            .check(
                subject.entity_id(),
                TokenScope::PUBLISH,
                0xABCD_EF00_AAAA_BBBB,
            )
            .is_err());
    }

    /// `is_valid_with_skew` widens both bounds by the supplied
    /// tolerance. Pinned at the boundary: half-a-window in admits;
    /// just past the window rejects. Both the past (Expired) and
    /// future (NotYetValid) sides are exercised — the skew applies
    /// symmetrically.
    #[test]
    fn is_valid_with_skew_accepts_inside_window_rejects_outside() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let skew: u64 = 60;

        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );

        // Token expired half-a-skew-window ago: still valid under
        // the configured skew, but strict `is_valid` rejects.
        token.not_after = current_timestamp() - skew / 2;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();
        assert!(
            token.is_valid_with_skew(skew).is_ok(),
            "is_valid_with_skew must accept tokens inside the past-skew window",
        );
        assert!(
            matches!(token.is_valid(), Err(TokenError::Expired)),
            "strict is_valid must reject the same token",
        );

        // Token expired past the window: must reject under both.
        token.not_after = current_timestamp() - skew - 5;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();
        assert!(
            matches!(token.is_valid_with_skew(skew), Err(TokenError::Expired)),
            "is_valid_with_skew must reject tokens past the past-skew window",
        );

        // Token not-yet-valid by half a window: accept under skew,
        // reject under strict.
        token.not_after = current_timestamp() + 3600;
        token.not_before = current_timestamp() + skew / 2;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();
        assert!(
            token.is_valid_with_skew(skew).is_ok(),
            "is_valid_with_skew must accept tokens inside the future-skew window",
        );
        assert!(
            matches!(token.is_valid(), Err(TokenError::NotYetValid)),
            "strict is_valid must reject the same token",
        );

        // Token not-yet-valid past the window: must reject under both.
        token.not_before = current_timestamp() + skew + 5;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();
        assert!(
            matches!(token.is_valid_with_skew(skew), Err(TokenError::NotYetValid),),
            "is_valid_with_skew must reject tokens past the future-skew window",
        );
    }

    /// Caches that never receive a WILDCARD token skip the
    /// wildcard-slot fallback on `check` miss. The fast path is
    /// observable via the public `len` / `check` API: insert a
    /// channel-bound token, query for the wrong channel, and
    /// confirm both the answer and (indirectly) that the
    /// wildcard-slot probe was elided.
    #[test]
    fn check_skips_wildcard_slot_when_no_wildcard_ever_inserted() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let cache = TokenCache::new();

        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0xAAAA,
            3600,
            0,
        );
        cache.insert(token).unwrap();

        // Wrong channel: must NotAuthorize. Pre-fix this took the
        // wildcard fallback path; post-fix it returns immediately
        // after the exact-slot miss because no wildcard was ever
        // inserted. Behaviour is identical (the slow path would
        // also have miss-then-deny), but cost is one DashMap probe
        // + iter cheaper.
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, 0xBBBB)
            .is_err());
    }

    /// Once a wildcard token has been inserted, `check` always
    /// walks the wildcard slot — the fast-path flag is set on
    /// insert and never cleared, so a later eviction doesn't
    /// disable the wildcard scan.
    #[test]
    fn check_walks_wildcard_slot_after_any_wildcard_insert() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let cache = TokenCache::new();

        let wildcard = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::WILDCARD),
            0,
            3600,
            0,
        );
        cache.insert(wildcard).unwrap();

        // The wildcard token authorizes every channel, so a check
        // for any channel succeeds.
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, 0xDEAD)
            .is_ok());
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, 0xBEEF)
            .is_ok());
    }

    /// TokenCache::with_clock_skew applies the configured tolerance
    /// to every `check` call. A token whose `not_after` is just
    /// past now is rejected by a strict cache but admitted by a
    /// cache constructed with sufficient skew.
    #[test]
    fn token_cache_with_clock_skew_admits_inside_window() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let channel: ChannelHash = 0x1234_5678_9ABC_DEF0;

        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            channel,
            3600,
            0,
        );
        // Expired 5 s ago.
        token.not_after = current_timestamp() - 5;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();

        // Strict cache rejects.
        let strict = TokenCache::new();
        strict.insert_unchecked(token.clone());
        assert!(strict
            .check(subject.entity_id(), TokenScope::PUBLISH, channel)
            .is_err());

        // Lenient cache admits.
        let lenient = TokenCache::with_clock_skew(60);
        lenient.insert_unchecked(token);
        assert!(lenient
            .check(subject.entity_id(), TokenScope::PUBLISH, channel)
            .is_ok());
    }

    /// Defence-in-depth: `TokenCache::check` cross-checks the
    /// token's signed `subject` field against the lookup key. The
    /// invariant holds today because inserts key by
    /// `token.subject.as_bytes()`, but a future refactor that ever
    /// keys by a derived value would otherwise silently authorize
    /// the wrong entity. The check fires here by directly inserting
    /// a token under a foreign subject — `insert_unchecked` is
    /// deliberately deliberate enough to bypass the normal keying
    /// invariant.
    #[test]
    fn check_rejects_token_keyed_under_mismatched_subject() {
        let issuer = EntityKeypair::generate();
        let real_subject = EntityKeypair::generate();
        let foreign_subject = EntityKeypair::generate();
        let channel: ChannelHash = 0x1234_5678_9ABC_DEF0;

        let token = PermissionToken::issue(
            &issuer,
            real_subject.entity_id().clone(),
            TokenScope::PUBLISH,
            channel,
            3600,
            0,
        );

        // Manually inject the token into the slot keyed by the
        // foreign subject's bytes. This is what a buggy refactor of
        // the keying scheme would produce.
        let cache = TokenCache::new();
        cache
            .tokens
            .entry((*foreign_subject.entity_id().as_bytes(), channel))
            .or_default()
            .push(CachedToken::unverified(token));

        // The cache slot exists for foreign_subject, but the inner
        // token's signed `subject` is real_subject. Check must
        // refuse — pre-fix the predicate matched any token in the
        // slot regardless of the inner field.
        assert!(cache
            .check(foreign_subject.entity_id(), TokenScope::PUBLISH, channel)
            .is_err());
    }

    /// Revocation floor is monotonic: bumping with a lower value is
    /// a no-op. Prevents accidental un-revocation under racing
    /// rotation attempts.
    #[test]
    fn revocation_floor_is_monotonic() {
        let issuer = EntityKeypair::generate();
        let registry = RevocationRegistry::new();
        registry.revoke_below(issuer.entity_id(), 5);
        assert_eq!(registry.floor(issuer.entity_id()), 5);
        // Lower value: no-op.
        registry.revoke_below(issuer.entity_id(), 2);
        assert_eq!(registry.floor(issuer.entity_id()), 5);
        // Higher value: advances.
        registry.revoke_below(issuer.entity_id(), 10);
        assert_eq!(registry.floor(issuer.entity_id()), 10);
    }

    /// A delegated child carries its **signer's** generation, never
    /// the parent's.
    ///
    /// The old rule copied `parent.issuer_generation` down. The child's
    /// issuer is the signer, so that stamped an epoch belonging to an
    /// entity that did not sign the child, and the floor consulted at
    /// verify time — the signer's — was compared against a number from
    /// someone else's rotation history.
    #[test]
    fn delegate_carries_the_signers_generation_not_the_parents() {
        let issuer = EntityKeypair::generate();
        let intermediate = EntityKeypair::generate();
        let leaf = EntityKeypair::generate();

        let parent = PermissionToken::try_issue_with_generation(
            &issuer,
            7,
            intermediate.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::DELEGATE),
            0xCAFE_BABE,
            3600,
            2,
        )
        .expect("issue at generation 7");
        assert_eq!(parent.issuer_generation, 7);

        let child = parent
            .delegate_with_generation(
                &intermediate,
                3,
                leaf.entity_id().clone(),
                TokenScope::PUBLISH,
            )
            .expect("delegate should succeed");
        assert_eq!(
            child.issuer_generation, 3,
            "child must carry the signer's generation, not the parent's 7"
        );
        assert_eq!(
            child.issuer,
            *intermediate.entity_id(),
            "test premise: the child's issuer is the signer"
        );
        child.verify().expect("child signature must verify");
    }

    /// The legacy `delegate()` stamps signer generation zero.
    ///
    /// It must not inherit. With the public issuance surface as it
    /// stands, every reachable parent is already generation zero, so
    /// this preserves observable behaviour while fixing the model —
    /// which is exactly why the old rule could be wrong for this long
    /// without anything failing.
    #[test]
    fn legacy_delegate_uses_signer_generation_zero() {
        let issuer = EntityKeypair::generate();
        let intermediate = EntityKeypair::generate();
        let leaf = EntityKeypair::generate();

        let parent = PermissionToken::try_issue_with_generation(
            &issuer,
            9,
            intermediate.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::DELEGATE),
            0xCAFE_BABE,
            3600,
            2,
        )
        .expect("issue at generation 9");

        let child = parent
            .delegate(&intermediate, leaf.entity_id().clone(), TokenScope::PUBLISH)
            .expect("delegate should succeed");
        assert_eq!(
            child.issuer_generation, 0,
            "legacy delegate must stamp signer generation zero, not \
             inherit the parent's 9"
        );
    }

    /// Code review 2026-10-11 RUST-2: a revoked subject's tokens are
    /// revoked whatever their issuer's floor — a floor bump on the device
    /// only reaches links the device signs, never the grant issued to it.
    #[test]
    fn a_revoked_subject_revokes_the_tokens_issued_to_it() {
        let root = EntityKeypair::generate();
        let device = EntityKeypair::generate();
        let other = EntityKeypair::generate();
        let grant = |subject: &EntityKeypair| {
            PermissionToken::try_issue_with_generation(
                &root,
                0,
                subject.entity_id().clone(),
                TokenScope::PUBLISH,
                0xFEED_FACE,
                3600,
                0,
            )
            .expect("root -> subject")
        };
        let to_device = grant(&device);
        let to_other = grant(&other);

        let registry = RevocationRegistry::new();
        registry.revoke_below(device.entity_id(), 1);
        assert!(
            !registry.is_revoked(&to_device),
            "a floor on the device does not reach its own grant"
        );

        registry.revoke_subject(device.entity_id());
        assert!(registry.is_subject_revoked(device.entity_id()));
        assert!(registry.is_revoked(&to_device));
        assert!(!registry.is_revoked(&to_other), "other subjects untouched");
    }

    /// Revocation stays transitive without inheritance.
    ///
    /// This is the property the old inheritance rule existed to
    /// provide, shown holding without it: revoking the root invalidates
    /// the chain through the link the root actually signed, and a
    /// sibling issuer at the same depth is untouched.
    #[test]
    fn revoking_an_ancestor_still_kills_the_chain_per_link() {
        let root = EntityKeypair::generate();
        let machine = EntityKeypair::generate();
        let gateway = EntityKeypair::generate();
        let sibling = EntityKeypair::generate();

        let full = TokenScope::PUBLISH.union(TokenScope::DELEGATE);
        let root_link = PermissionToken::try_issue_with_generation(
            &root,
            4,
            machine.entity_id().clone(),
            full,
            0xFEED_FACE,
            3600,
            3,
        )
        .expect("root -> machine");
        let machine_link = root_link
            .delegate_with_generation(&machine, 2, gateway.entity_id().clone(), full)
            .expect("machine -> gateway");

        assert_eq!(root_link.issuer_generation, 4);
        assert_eq!(machine_link.issuer_generation, 2);

        let registry = RevocationRegistry::new();
        assert!(!registry.is_revoked(&root_link));
        assert!(!registry.is_revoked(&machine_link));

        // Revoke the root. The root-issued link dies; that is the link
        // the root signed and the one a chain walk checks against
        // root's floor.
        registry.revoke_below(root.entity_id(), 5);
        assert!(
            registry.is_revoked(&root_link),
            "the root-issued link must fall below root's new floor"
        );
        assert!(
            !registry.is_revoked(&machine_link),
            "machine's own link is governed by machine's floor — chain \
             invalidation comes from the broken root link, not from \
             stamping root's epoch onto machine's signature"
        );

        // Revoking machine kills the machine-issued link.
        registry.revoke_below(machine.entity_id(), 3);
        assert!(registry.is_revoked(&machine_link));

        // A sibling issuer at the same depth is untouched by either.
        let sibling_link = PermissionToken::try_issue_with_generation(
            &sibling,
            0,
            gateway.entity_id().clone(),
            full,
            0xFEED_FACE,
            3600,
            1,
        )
        .expect("sibling -> gateway");
        assert!(
            !registry.is_revoked(&sibling_link),
            "floors are per-issuer; a sibling must survive"
        );
    }

    /// A token bound to channel hash `H_a` (u64) must NOT authorize a
    /// channel whose hash `H_b` collides with `H_a` only in the low
    /// 32 bits. Pre-widening, ChannelHash was xxh3_64(name) as u32, so
    /// any two names sharing the low 32 bits of the xxh3_64 digest
    /// hashed equal. Now the cache and `authorizes` consume the full
    /// u64, so two hashes that differ in the high 32 bits cannot
    /// authorize each other — closing the targeted-collision attack
    /// on the token fast path.
    #[test]
    fn token_cache_check_distinguishes_u32_aliased_u64_hashes() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let cache = TokenCache::new();
        // Two hashes that share the low 32 bits but differ in the high
        // 32 bits — exactly the shape a 2^32 grinding attack would have
        // produced under the old `as u32` cast.
        let h_a: ChannelHash = 0x0000_0001_DEAD_BEEF;
        let h_b: ChannelHash = 0xDEAD_BEEF_DEAD_BEEF;
        assert_ne!(h_a, h_b);
        assert_eq!(h_a as u32, h_b as u32, "test setup: low 32 must alias");

        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            h_a,
            3600,
            0,
        );
        cache.insert(token).expect("token should verify");

        // The legitimate channel admits the token.
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, h_a)
            .is_ok());
        // The u32-aliased channel must NOT admit it.
        assert!(
            cache
                .check(subject.entity_id(), TokenScope::PUBLISH, h_b)
                .is_err(),
            "token bound to h_a must not authorize h_b that aliases on low 32 bits"
        );
    }

    #[test]
    fn test_token_cache_wildcard() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let cache = TokenCache::new();

        // Wildcard token: explicit WILDCARD scope bit.
        let token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::WILDCARD),
            0,
            3600,
            0,
        );
        let _ = cache.insert(token);

        // Should match any channel
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, 0xABCD)
            .is_ok());
        assert!(cache
            .check(subject.entity_id(), TokenScope::PUBLISH, 0x1234)
            .is_ok());
    }

    // ---- Regression tests for Cubic AI findings ----

    #[test]
    fn test_regression_wildcard_fallback_not_blocked_by_expired_channel_token() {
        // Regression: token.is_valid()? short-circuited on an expired
        // channel-specific token, preventing the wildcard fallback from
        // being reached.
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let cache = TokenCache::new();

        // Insert an expired channel-specific token. Mint with
        // TTL=1 (try_issue rejects 0), then backdate not_after to
        // force expiry.
        let mut expired_token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0xABCD,
            1,
            0,
        );
        // Force expiry by setting not_after to the past
        expired_token.not_after = 0;
        // Re-sign with the modified field
        let payload = expired_token.signed_payload();
        expired_token.signature = issuer.sign(&payload).to_bytes();
        cache.insert_unchecked(expired_token);

        // Insert a valid wildcard token (explicit WILDCARD scope bit).
        let wildcard_token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::WILDCARD),
            0,
            3600,
            0,
        );
        cache.insert_unchecked(wildcard_token);

        // The wildcard should be reached despite the expired channel token
        assert!(
            cache
                .check(subject.entity_id(), TokenScope::PUBLISH, 0xABCD)
                .is_ok(),
            "wildcard fallback must not be blocked by expired channel-specific token"
        );
    }

    #[test]
    fn test_regression_delegate_rejects_expired_parent() {
        // Regression: delegate() minted child tokens from an invalid parent
        // because it never called is_valid() on the parent.
        let root = EntityKeypair::generate();
        let node_a = EntityKeypair::generate();
        let node_b = EntityKeypair::generate();

        let mut token = PermissionToken::issue(
            &root,
            node_a.entity_id().clone(),
            TokenScope::ALL,
            0,
            3600,
            2,
        );
        // Force expiry
        token.not_after = 0;
        let payload = token.signed_payload();
        token.signature = root.sign(&payload).to_bytes();

        let result = token.delegate(&node_a, node_b.entity_id().clone(), TokenScope::PUBLISH);
        assert_eq!(
            result.unwrap_err(),
            TokenError::Expired,
            "delegation from expired parent must be rejected"
        );
    }

    #[test]
    fn test_regression_insert_rejects_tampered_token() {
        // Regression: insert() accepted self-signed/tampered tokens
        // because it did not verify the signature.
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        // Tamper: change scope after signing
        token.scope = TokenScope::ADMIN;

        let cache = TokenCache::new();
        assert!(
            cache.insert(token).is_err(),
            "insert must reject tampered token"
        );
        assert_eq!(cache.len(), 0, "tampered token must not be cached");
    }

    // ========================================================================
    // Cubic-flagged P1/P2 regressions
    // ========================================================================

    /// Regression for a cubic-flagged P1: TokenCache used to key on
    /// `(subject, channel_hash)` and store a single token per slot,
    /// so inserting a SUBSCRIBE token after a PUBLISH token
    /// silently overwrote the earlier one. Both must coexist.
    #[test]
    fn cache_coexists_tokens_of_different_scopes_for_same_channel() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let channel = 0xABCD;

        let publish_tok = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            channel,
            3600,
            0,
        );
        let subscribe_tok = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            channel,
            3600,
            0,
        );

        let cache = TokenCache::new();
        cache.insert(publish_tok).expect("insert publish");
        cache.insert(subscribe_tok).expect("insert subscribe");

        // Both authorizations must pass — the second insert used to
        // clobber the first because the cache was keyed without
        // considering scope.
        assert!(
            cache
                .check(subject.entity_id(), TokenScope::PUBLISH, channel)
                .is_ok(),
            "publish auth lost after subscribe insert",
        );
        assert!(
            cache
                .check(subject.entity_id(), TokenScope::SUBSCRIBE, channel)
                .is_ok(),
            "subscribe auth lost",
        );
    }

    /// Regression for a cubic-flagged P2: after the storage change
    /// from `PermissionToken` to `Vec<PermissionToken>` per slot,
    /// `TokenCache::len()` kept returning `self.tokens.len()` —
    /// the slot count, not the token count. FFI / binding metrics
    /// silently undercounted whenever a slot held more than one
    /// scope. This test exercises the multi-scope case: two tokens
    /// share a slot, so a slot count of 1 coexists with a token
    /// count of 2 — `len()` must report 2.
    #[test]
    fn cache_len_reports_total_tokens_not_slot_count() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let channel = 0xFEED;

        let cache = TokenCache::new();
        assert_eq!(cache.len(), 0);

        // Two tokens, same (subject, channel) slot, different scopes
        // — coexist in one Vec per `insert_unchecked`.
        cache
            .insert(PermissionToken::issue(
                &issuer,
                subject.entity_id().clone(),
                TokenScope::PUBLISH,
                channel,
                3600,
                0,
            ))
            .expect("insert publish");
        cache
            .insert(PermissionToken::issue(
                &issuer,
                subject.entity_id().clone(),
                TokenScope::SUBSCRIBE,
                channel,
                3600,
                0,
            ))
            .expect("insert subscribe");

        assert_eq!(
            cache.len(),
            2,
            "len() must sum per-slot Vec lengths — two scopes in one slot means two tokens",
        );

        // A third token with a different channel lives in its own
        // slot, bumping both slot count and token count to 2 / 3.
        cache
            .insert(PermissionToken::issue(
                &issuer,
                subject.entity_id().clone(),
                TokenScope::PUBLISH,
                0xBEEF,
                3600,
                0,
            ))
            .expect("insert publish-other");
        assert_eq!(
            cache.len(),
            3,
            "len() after a second slot must reflect 3 tokens total, not 2 slots",
        );
    }

    /// Regression for the other half of the cache semantic: issuing
    /// a SECOND token with the same scope as an existing one
    /// should **replace** it, not stack. Otherwise repeated refreshes
    /// leak linear memory.
    #[test]
    fn cache_same_scope_reinsert_replaces_not_stacks() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let channel = 0xABCD;

        let cache = TokenCache::new();
        for _ in 0..10 {
            let tok = PermissionToken::issue(
                &issuer,
                subject.entity_id().clone(),
                TokenScope::SUBSCRIBE,
                channel,
                3600,
                0,
            );
            cache.insert(tok).expect("insert");
        }
        // All ten had scope=SUBSCRIBE. The cache should hold one
        // entry total (the most recent), not ten.
        assert_eq!(
            cache.len(),
            1,
            "repeated inserts with the same scope must replace, not stack",
        );
    }

    /// Regression for a cubic-flagged P2: `from_bytes` used to
    /// accept any buffer ≥ WIRE_SIZE, silently ignoring trailing
    /// bytes. Concatenated / corrupted payloads must fail cleanly.
    #[test]
    fn from_bytes_rejects_trailing_garbage() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let tok = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        let mut bytes = tok.to_bytes();
        assert_eq!(bytes.len(), PermissionToken::WIRE_SIZE);
        // Fresh bytes parse fine.
        assert!(PermissionToken::from_bytes(&bytes).is_ok());

        // Append trailing garbage — parser must now refuse.
        bytes.push(0xFF);
        assert!(
            matches!(
                PermissionToken::from_bytes(&bytes),
                Err(TokenError::InvalidFormat)
            ),
            "trailing byte must reject as InvalidFormat",
        );

        // Truncate by one — also refused (already was, but lock in).
        let truncated = &tok.to_bytes()[..PermissionToken::WIRE_SIZE - 1];
        assert!(matches!(
            PermissionToken::from_bytes(truncated),
            Err(TokenError::InvalidFormat)
        ));
    }

    fn tok_for(issuer: &EntityKeypair, subject: &EntityKeypair) -> PermissionToken {
        PermissionToken::issue(
            issuer,
            subject.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            0xABCD,
            3600,
            0,
        )
    }

    #[test]
    fn token_chain_roundtrips_single_and_multi() {
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let c = EntityKeypair::generate();

        for tokens in [
            vec![tok_for(&a, &b)],
            vec![tok_for(&a, &b), tok_for(&b, &c)],
        ] {
            let chain = TokenChain {
                tokens: tokens.clone(),
            };
            let bytes = chain.to_bytes();
            assert_eq!(bytes.len(), 1 + tokens.len() * PermissionToken::WIRE_SIZE);
            let decoded = TokenChain::from_bytes(&bytes).expect("roundtrip");
            assert_eq!(decoded.tokens.len(), tokens.len());
            // Compare via per-token wire bytes (PermissionToken isn't Eq).
            for (orig, got) in tokens.iter().zip(decoded.tokens.iter()) {
                assert_eq!(orig.to_bytes(), got.to_bytes());
            }
        }
    }

    #[test]
    fn token_chain_from_bytes_rejects_malformed() {
        // Empty.
        assert!(matches!(
            TokenChain::from_bytes(&[]),
            Err(TokenError::InvalidFormat)
        ));
        // Zero count.
        assert!(matches!(
            TokenChain::from_bytes(&[0u8]),
            Err(TokenError::InvalidFormat)
        ));
        // Count past MAX_CHAIN_DEPTH.
        let over = (MAX_CHAIN_DEPTH + 1) as u8;
        let mut buf = vec![over];
        buf.resize(1 + (over as usize) * PermissionToken::WIRE_SIZE, 0u8);
        assert!(matches!(
            TokenChain::from_bytes(&buf),
            Err(TokenError::InvalidFormat)
        ));
        // Count says 1 but body length is wrong (trailing garbage).
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let mut ok = TokenChain::single(tok_for(&a, &b)).to_bytes();
        ok.push(0xFF);
        assert!(matches!(
            TokenChain::from_bytes(&ok),
            Err(TokenError::InvalidFormat)
        ));
    }

    /// Regression (C-1): a slot holding a SUBSCRIBE *and* a PUBLISH
    /// token for the same (subject, channel) must hand back the token
    /// matching the requested scope — `get` (scope-agnostic) could
    /// return either depending on slot order, which made the publish
    /// path intermittently deny a node that held a valid PUBLISH grant.
    #[test]
    fn get_for_action_selects_token_by_scope() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let channel_hash = 0x1234u64;
        let cache = TokenCache::new();

        cache.insert_unchecked(PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            channel_hash,
            3600,
            0,
        ));
        cache.insert_unchecked(PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            channel_hash,
            3600,
            0,
        ));

        let pubt = cache
            .get_for_action(subject.entity_id(), TokenScope::PUBLISH, channel_hash)
            .expect("a PUBLISH token is cached");
        assert!(pubt.authorizes(TokenScope::PUBLISH, channel_hash));

        let sub = cache
            .get_for_action(subject.entity_id(), TokenScope::SUBSCRIBE, channel_hash)
            .expect("a SUBSCRIBE token is cached");
        assert!(sub.authorizes(TokenScope::SUBSCRIBE, channel_hash));

        // A scope nobody holds yields nothing rather than a wrong-scope
        // token.
        assert!(cache
            .get_for_action(subject.entity_id(), TokenScope::DELEGATE, channel_hash)
            .is_none());
    }

    /// `verify_authorizes_presigned` skips the ed25519 verifies but must
    /// still enforce the checks that can change after the first verify:
    /// leaf binding, revocation, and (implicitly) time bounds. Only the
    /// immutable signature is trusted.
    #[test]
    fn presigned_verify_still_enforces_policy() {
        let owner = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let channel_hash = 0xFEEDu64;
        let roots = [owner.entity_id().clone()];

        let chain = TokenChain::single(PermissionToken::issue(
            &owner,
            subject.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            channel_hash,
            3600,
            0,
        ));

        // Fresh registry: both full and presigned accept the presenter.
        let rev = RevocationRegistry::new();
        assert!(chain
            .verify_authorizes(
                TokenScope::SUBSCRIBE,
                channel_hash,
                subject.entity_id(),
                &roots,
                &rev,
                0,
            )
            .is_ok());
        assert!(chain
            .verify_authorizes_presigned(
                TokenScope::SUBSCRIBE,
                channel_hash,
                subject.entity_id(),
                &roots,
                &rev,
                0,
            )
            .is_ok());

        // Wrong presenter is rejected on the presigned path too.
        let attacker = EntityKeypair::generate();
        assert!(chain
            .verify_authorizes_presigned(
                TokenScope::SUBSCRIBE,
                channel_hash,
                attacker.entity_id(),
                &roots,
                &rev,
                0,
            )
            .is_err());

        // Revoking the issuer rejects on the presigned path too — the
        // revocation floor is re-checked even though signatures aren't.
        rev.revoke_below(owner.entity_id(), 1);
        assert!(matches!(
            chain.verify_authorizes_presigned(
                TokenScope::SUBSCRIBE,
                channel_hash,
                subject.entity_id(),
                &roots,
                &rev,
                0,
            ),
            Err(TokenError::Revoked)
        ));
    }

    /// M3 (2026-07-31 audit): the TTL ceiling must hold on RECEIPT, not
    /// only at issuance.
    ///
    /// `try_issue` refuses an overlong `duration_secs`, but that bound
    /// never travelled with the token — `from_bytes` reads the
    /// timestamps as opaque `u64`s and verification only asked whether
    /// the token was currently inside its window. So a compromised
    /// root, a rolled-back build, or any alternate implementation could
    /// sign a century-long credential and every receiver honoured it,
    /// while `MAX_TOKEN_TTL_SECS`'s rustdoc claimed it capped the blast
    /// radius of a leak.
    ///
    /// Built the way a hostile peer would: hand-set the window, then
    /// sign, so the signature is genuinely valid.
    #[test]
    fn overlong_remote_token_is_rejected_on_receipt() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            0xFEED,
            3600,
            0,
        );
        // A century, currently live.
        let now = current_timestamp();
        token.not_before = now - 10;
        token.not_after = now + MAX_TOKEN_TTL_SECS * 100;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();

        assert!(
            token.verify().is_ok(),
            "precondition: the signature must be genuinely valid — this is \
             not a forgery test"
        );
        assert!(
            matches!(token.is_valid(), Err(TokenError::TtlTooLong)),
            "a live token with a century-wide window must be rejected on receipt"
        );
        assert!(
            matches!(token.is_valid_with_skew(60), Err(TokenError::TtlTooLong)),
            "skew tolerance must not launder an overlong window"
        );

        // And it must not authorize through the cache either — the
        // seam matters, not just `is_valid`.
        let cache = TokenCache::new();
        cache.insert_unchecked(token.clone());
        assert!(
            cache
                .check(subject.entity_id(), TokenScope::SUBSCRIBE, 0xFEED)
                .is_err(),
            "TokenCache::check must not authorize an overlong token"
        );
        assert!(
            cache
                .get_for_action(subject.entity_id(), TokenScope::SUBSCRIBE, 0xFEED)
                .is_none(),
            "get_for_action must not hand back an overlong token"
        );
    }

    /// Exactly at the ceiling is still honoured — the bound is a
    /// ceiling, not an off-by-one that invalidates max-TTL tokens.
    #[test]
    fn token_at_exactly_max_ttl_is_accepted_on_receipt() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        let mut token = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            0xFEED,
            3600,
            0,
        );
        let now = current_timestamp();
        token.not_before = now;
        token.not_after = now + MAX_TOKEN_TTL_SECS;
        let payload = token.signed_payload();
        token.signature = issuer.sign(&payload).to_bytes();

        assert!(
            token.is_valid().is_ok(),
            "a token exactly at MAX_TOKEN_TTL_SECS must remain valid"
        );
    }

    /// A chain link with an overlong window is rejected too, on both
    /// the full-verify and the presigned (hot) path — the presigned
    /// path skips signatures but must not skip this.
    #[test]
    fn overlong_chain_link_is_rejected_on_both_verify_paths() {
        let root = EntityKeypair::generate();
        let leaf = EntityKeypair::generate();
        let channel: ChannelHash = 0xC0FFEE;

        let mut token = PermissionToken::issue(
            &root,
            leaf.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            channel,
            3600,
            0,
        );
        let now = current_timestamp();
        token.not_before = now - 10;
        token.not_after = now + MAX_TOKEN_TTL_SECS * 100;
        let payload = token.signed_payload();
        token.signature = root.sign(&payload).to_bytes();

        let chain = TokenChain::single(token);
        let roots = [root.entity_id().clone()];
        let rev = RevocationRegistry::new();

        assert!(matches!(
            chain.verify_authorizes(
                TokenScope::SUBSCRIBE,
                channel,
                leaf.entity_id(),
                &roots,
                &rev,
                0
            ),
            Err(TokenError::TtlTooLong)
        ));
        assert!(
            matches!(
                chain.verify_authorizes_presigned(
                    TokenScope::SUBSCRIBE,
                    channel,
                    leaf.entity_id(),
                    &roots,
                    &rev,
                    0
                ),
                Err(TokenError::TtlTooLong)
            ),
            "the presigned path skips signature checks, not window checks"
        );
    }

    /// Security audit H3: an unbounded TTL is rejected at issue time.
    ///
    /// Pre-fix `issue()` saturated `now + u64::MAX` into a token whose
    /// `not_after == u64::MAX` — a never-expiring credential retirable
    /// only via the advisory revocation floor. `try_issue` now returns
    /// `TtlTooLong` for any `duration_secs > MAX_TOKEN_TTL_SECS`, and
    /// the panicking `issue` wrapper turns that into a clear panic.
    #[test]
    fn issue_rejects_ttl_above_max() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();

        // u64::MAX (the old "immortal token" input) is rejected.
        assert!(matches!(
            PermissionToken::try_issue(
                &issuer,
                subject.entity_id().clone(),
                TokenScope::PUBLISH,
                0,
                u64::MAX,
                0,
            ),
            Err(TokenError::TtlTooLong)
        ));

        // One second past the ceiling is rejected.
        assert!(matches!(
            PermissionToken::try_issue(
                &issuer,
                subject.entity_id().clone(),
                TokenScope::PUBLISH,
                0,
                MAX_TOKEN_TTL_SECS + 1,
                0,
            ),
            Err(TokenError::TtlTooLong)
        ));

        // Exactly the ceiling is accepted and produces a bounded,
        // non-saturated expiry.
        let tok = PermissionToken::try_issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            MAX_TOKEN_TTL_SECS,
            0,
        )
        .expect("max-TTL token must issue");
        assert!(tok.not_after < u64::MAX, "expiry must not saturate");
        assert!(tok.is_valid().is_ok());
        assert!(tok.verify().is_ok());
    }

    /// The panicking `issue` wrapper surfaces an over-long TTL as a
    /// panic rather than minting an immortal token.
    #[test]
    #[should_panic(expected = "MAX_TOKEN_TTL_SECS")]
    fn issue_panics_on_ttl_above_max() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let _ = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            u64::MAX,
            0,
        );
    }

    /// Security audit M2: `TokenCache` clock-skew tolerance is clamped
    /// to `MAX_TOKEN_CLOCK_SKEW_SECS` so a misconfiguration can't widen
    /// every token's validity window without bound.
    #[test]
    fn clock_skew_is_clamped_to_max() {
        // Constructor clamps.
        let cache = TokenCache::with_clock_skew(u64::MAX);
        assert_eq!(cache.clock_skew_secs(), MAX_TOKEN_CLOCK_SKEW_SECS);

        // Setter clamps.
        let mut cache = TokenCache::new();
        cache.set_clock_skew(u64::MAX);
        assert_eq!(cache.clock_skew_secs(), MAX_TOKEN_CLOCK_SKEW_SECS);

        // In-range values pass through unchanged.
        let cache = TokenCache::with_clock_skew(TOKEN_CLOCK_SKEW_SECS_RECOMMENDED);
        assert_eq!(cache.clock_skew_secs(), TOKEN_CLOCK_SKEW_SECS_RECOMMENDED);
    }

    /// Regression for a cubic-flagged P2: `delegate()` computed the
    /// child's TTL as `parent.not_after - current_timestamp()` and
    /// then passed that duration back through `issue()`, which
    /// re-reads `current_timestamp()`. When the parent was close
    /// to expiry the double-read shaved meaningful lifetime off
    /// the child — in the worst case, a child token born already
    /// expired. The fix copies `parent.not_after` directly.
    #[test]
    fn delegate_preserves_parent_not_after() {
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let c = EntityKeypair::generate();

        let parent = PermissionToken::issue(
            &a,
            b.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::DELEGATE),
            0,
            3600,
            2,
        );

        let child = parent
            .delegate(&b, c.entity_id().clone(), TokenScope::PUBLISH)
            .expect("delegate");

        assert_eq!(
            child.not_after, parent.not_after,
            "child's not_after must equal parent's, not some smaller value \
             derived from a second clock read",
        );
        // child.not_before was stamped by the child's own clock
        // read, so it's ≥ parent.not_before — which is correct.
        assert!(child.not_before >= parent.not_before);
        assert!(child.verify().is_ok());
    }

    // ========================================================================
    // TEST_COVERAGE_PLAN §P2-9 — TokenCache concurrency safety.
    //
    // The cache is a DashMap, so entry-level writes are atomic,
    // but the mesh-side usage pattern runs insert / check /
    // evict_expired on the same entry from three different
    // tokio tasks under load. These tests pin: no panic, no
    // torn reads, terminal state coherent.
    // ========================================================================

    /// Concurrent `insert_unchecked` (authorize) + `check`
    /// (authorize-gate) + `evict_expired` (sweep) on the same
    /// subject+channel must not panic or produce an inconsistent
    /// terminal state. The observer thread's `check` must always
    /// return a deterministic `Ok(())` or `Err(NotAuthorized)`
    /// — never a corrupted DashMap state (which would manifest
    /// as a panic inside `iter().any(...)`).
    #[test]
    fn concurrent_insert_check_evict_is_panic_free() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let cache = Arc::new(TokenCache::new());
        let issuer = EntityKeypair::generate();
        let subject_kp = EntityKeypair::generate();
        let subject_id = subject_kp.entity_id().clone();
        let channel_hash: ChannelHash = 0xABCD;
        let iters = 500u32;
        // Start barrier — without it thread scheduling can let
        // the evictor run its whole loop before the inserter
        // even starts, trivializing the race.
        let start = Arc::new(Barrier::new(3));

        // Inserter: re-issue + replace the token on each
        // iteration. Each insert overwrites the previous entry
        // (same scope → `insert_unchecked`'s `iter_mut().find`
        // path replaces rather than pushes).
        let inserter = {
            let cache = cache.clone();
            let issuer = issuer.clone();
            let subject_id = subject_id.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                for _ in 0..iters {
                    let token = PermissionToken::issue(
                        &issuer,
                        subject_id.clone(),
                        TokenScope::SUBSCRIBE,
                        channel_hash,
                        300,
                        0,
                    );
                    cache.insert_unchecked(token);
                }
            })
        };

        // Checker: gate queries fire on the hot path. Must not
        // panic, must return a deterministic Result.
        let checker = {
            let cache = cache.clone();
            let subject_id = subject_id.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                for _ in 0..iters {
                    let _ = cache.check(&subject_id, TokenScope::SUBSCRIBE, channel_hash);
                }
            })
        };

        // Evictor: periodic sweep. `evict_expired` walks every
        // slot and retains only not-yet-expired tokens; with
        // 300 s TTLs and a sub-second test, no tokens expire so
        // no entries should actually be removed, but the retain
        // closure must run safely against the writer.
        let evictor = {
            let cache = cache.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                for _ in 0..iters {
                    cache.evict_expired();
                }
            })
        };

        inserter.join().expect("inserter panicked");
        checker.join().expect("checker panicked");
        evictor.join().expect("evictor panicked");

        // Terminal state: exactly one token present for this
        // (subject, channel_hash, SUBSCRIBE) slot. The inserter
        // replaced on every iteration — the final token must
        // be valid, and `check` must return Ok(()) against it.
        assert!(
            cache
                .check(&subject_id, TokenScope::SUBSCRIBE, channel_hash)
                .is_ok(),
            "terminal check must succeed — the last insert's token is unexpired",
        );
        assert_eq!(
            cache.len(),
            1,
            "exactly one token should remain (same-scope replace path); got {}",
            cache.len(),
        );
    }

    /// A token that expires mid-test must be dropped by a
    /// concurrent `evict_expired`. The checker's `check` must
    /// return `Ok(())` while the token is still valid and
    /// consistently `Err(NotAuthorized)` after eviction, never
    /// a panic from a retain that ran mid-iter.
    #[test]
    fn evict_expired_races_with_check_without_panic() {
        use std::sync::{Arc, Barrier};
        use std::thread;
        use std::time::Duration;

        let cache = Arc::new(TokenCache::new());
        let issuer = EntityKeypair::generate();
        let subject_kp = EntityKeypair::generate();
        let subject_id = subject_kp.entity_id().clone();
        let channel_hash: ChannelHash = 0xBEEF;

        // Short-lived token: 3 s TTL. Insert it then let it
        // expire naturally during the race.
        //
        // `current_timestamp` is second-resolution, so a 1 s TTL has
        // a ~1 s race window: insert at the very end of second T can
        // produce `not_after == T + 1` while the immediate post-
        // insert check already runs in second T + 1 (`now >=
        // not_after` → Expired). 3 s of headroom keeps the pre-
        // expiry check robust without lengthening the race body.
        let token = PermissionToken::issue(
            &issuer,
            subject_id.clone(),
            TokenScope::PUBLISH,
            channel_hash,
            3, // 3-second TTL
            0,
        );
        cache.insert_unchecked(token);
        assert!(
            cache
                .check(&subject_id, TokenScope::PUBLISH, channel_hash)
                .is_ok(),
            "pre-expiry check should succeed",
        );

        let start = Arc::new(Barrier::new(2));
        let checker = {
            let cache = cache.clone();
            let subject_id = subject_id.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                for _ in 0..2_000 {
                    // Outcome may transition from Ok → Err
                    // exactly once during this loop as the TTL
                    // elapses. Either result is valid; panic
                    // is not.
                    let _ = cache.check(&subject_id, TokenScope::PUBLISH, channel_hash);
                }
            })
        };
        let evictor = {
            let cache = cache.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                for _ in 0..2_000 {
                    cache.evict_expired();
                }
            })
        };

        // Wait for TTL to elapse. `current_timestamp` is
        // second-resolution, so 3.5 s of wall clock guarantees
        // `not_after` < `now` for the 3 s TTL above.
        thread::sleep(Duration::from_millis(3_500));

        checker.join().expect("checker panicked");
        evictor.join().expect("evictor panicked");

        // Terminal: a fresh evict + check — the token's TTL
        // has expired and the evictor swept at least once since,
        // so check must return NotAuthorized.
        cache.evict_expired();
        match cache.check(&subject_id, TokenScope::PUBLISH, channel_hash) {
            Err(TokenError::NotAuthorized) => {}
            other => panic!("expected NotAuthorized after TTL + evict; got {other:?}"),
        }
    }

    // ========================================================================
    // TokenCache must bound slot growth and within-slot growth
    // ========================================================================

    /// Helper: build a token whose subject is the bytes of `subject_seed`
    /// padded into an EntityId, on `channel_hash`. We bypass the
    /// `insert(...)` signature-verify path by issuing real tokens —
    /// this is a fast-enough way to get many distinct subjects.
    fn issue_token_for(seed: u64, channel_hash: ChannelHash, scope: TokenScope) -> PermissionToken {
        let issuer = EntityKeypair::generate();
        // EntityKeypair::generate uses entropy; we just need many
        // distinct subjects, so a per-iteration generate is fine
        // (the test caps iteration counts).
        let _ = seed;
        let subject = EntityKeypair::generate();
        PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            scope,
            channel_hash,
            3600,
            0,
        )
    }

    /// Once `MAX_TOKEN_SLOTS` distinct slot keys are present,
    /// further `insert_unchecked` calls with NOVEL keys must NOT
    /// admit a new slot. Existing-slot refresh paths still work
    /// (covered by `replays_existing_subject_when_slot_cap_is_full`
    /// below). Pre-fix the cache grew linearly with peer-supplied
    /// `(subject, channel_hash)` cardinality.
    ///
    /// Setup uses a single subject and varies `channel_hash` so
    /// the slot keys differ — this avoids spending O(slots) ed25519
    /// keypair generations.
    #[test]
    fn insert_unchecked_drops_novel_slot_when_at_max_token_slots() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let cache = TokenCache::new();

        // Fill the cache to capacity using the same subject with
        // varying channel_hash. `MAX_TOKEN_SLOTS` is 65_536; channel
        // hash is `ChannelHash` (u64, ~18 EB distinct values), so we
        // pack the cache to capacity by varying the low bits.
        // Building 65_536 PermissionTokens would do 65_536 ed25519
        // signs, which is too slow for a unit test — instead we
        // pre-build one template and clone with mutated
        // channel_hash. The signature stops being valid after the
        // mutation, but `insert_unchecked` skips verify, so the
        // cache shape under test is identical to the real path.
        let template = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        for ch in 0u32..MAX_TOKEN_SLOTS as u32 {
            let mut t = template.clone();
            t.channel_hash = ch as ChannelHash;
            cache.insert_unchecked(t);
        }
        let len_before_overflow = cache.tokens.len();
        assert_eq!(
            len_before_overflow, MAX_TOKEN_SLOTS,
            "test setup: cache must be filled to capacity",
        );

        // A NOVEL slot key — different subject, channel_hash=0 — must
        // be dropped at the cap.
        let other_subject = EntityKeypair::generate();
        let novel = PermissionToken::issue(
            &issuer,
            other_subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        cache.insert_unchecked(novel);

        assert_eq!(
            cache.tokens.len(),
            MAX_TOKEN_SLOTS,
            "novel slot must be rejected at MAX_TOKEN_SLOTS cap",
        );
    }

    /// At capacity, refreshing an EXISTING slot key (same subject +
    /// same channel_hash) must still succeed — we only refuse novel
    /// keys. Pins that the cap doesn't accidentally lock out
    /// legitimate token refreshes once a peer-driven flood has filled
    /// the cache.
    #[test]
    fn insert_unchecked_replays_existing_subject_when_slot_cap_is_full() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let cache = TokenCache::new();

        // Fill to capacity.
        let template = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        for ch in 0u32..MAX_TOKEN_SLOTS as u32 {
            let mut t = template.clone();
            t.channel_hash = ch as ChannelHash;
            cache.insert_unchecked(t);
        }
        assert_eq!(cache.tokens.len(), MAX_TOKEN_SLOTS);

        // Refresh an existing slot (subject + channel_hash=42 already
        // present). Must succeed — same scope replaces same scope.
        let mut refresh = template.clone();
        refresh.channel_hash = 42;
        refresh.nonce = 9999;
        cache.insert_unchecked(refresh);

        assert_eq!(cache.tokens.len(), MAX_TOKEN_SLOTS, "slot count unchanged");
        let slot = cache
            .tokens
            .get(&(*subject.entity_id().as_bytes(), 42 as ChannelHash))
            .unwrap();
        assert_eq!(slot.value().len(), 1, "still one token in slot");
        assert_eq!(
            slot.value()[0].token.nonce,
            9999,
            "refresh replaced the token"
        );
    }

    /// Within a single slot, novel scope bitfields stack up to
    /// `MAX_TOKENS_PER_SLOT`; beyond that the new-scope path drops
    /// silently. Refreshing an existing scope still wins.
    #[test]
    fn insert_unchecked_caps_within_slot_token_count() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let cache = TokenCache::new();

        // Pack the slot with MAX_TOKENS_PER_SLOT distinct-scope
        // tokens. We use the bitfield directly via from_bits to
        // produce many distinct scope values cheaply. Each token
        // stays at the same (subject, channel_hash) so they share
        // a slot.
        let channel: ChannelHash = 0xCAFE;
        let template = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            channel,
            3600,
            0,
        );
        for i in 0..MAX_TOKENS_PER_SLOT as u32 {
            let mut t = template.clone();
            // Vary the high bits so each scope value is distinct
            // AND has the WILDCARD bit (0b1_0000 / 0x10) consistently
            // *un*set — otherwise tokens with WILDCARD set would
            // route to `slot_channel = 0` and split off into a
            // different slot, dodging the within-slot cap test.
            // Shift `i` past the WILDCARD bit so it never
            // accidentally lights up.
            t.scope = TokenScope::from_bits(0x10_0000 | (i << 8));
            cache.insert_unchecked(t);
        }
        let slot_before = cache
            .tokens
            .get(&(*subject.entity_id().as_bytes(), channel))
            .unwrap();
        assert_eq!(
            slot_before.value().len(),
            MAX_TOKENS_PER_SLOT,
            "test setup: slot must be packed to within-slot cap",
        );
        drop(slot_before); // release DashMap ref before the next op

        // A token with a NOVEL scope bitfield must be dropped.
        // Use a value that ALSO doesn't set the WILDCARD bit so it
        // routes to the same slot as the packed entries.
        let novel_scope_bits = 0x20_0000u32;
        let mut over = template.clone();
        over.scope = TokenScope::from_bits(novel_scope_bits);
        cache.insert_unchecked(over);
        let slot_after = cache
            .tokens
            .get(&(*subject.entity_id().as_bytes(), channel))
            .unwrap();
        assert_eq!(
            slot_after.value().len(),
            MAX_TOKENS_PER_SLOT,
            "novel scope must be rejected at MAX_TOKENS_PER_SLOT",
        );
        assert!(
            slot_after
                .value()
                .iter()
                .all(|t| t.token.scope.bits() != novel_scope_bits),
            "the dropped scope must not be present in the slot",
        );

        // Refresh of an EXISTING scope still wins, even at cap.
        let _ = issue_token_for; // silence unused warning if future tests don't need it
        drop(slot_after);
        // Refresh the i=0 entry — its scope was 0x10_0000.
        let mut refresh = template.clone();
        refresh.scope = TokenScope::from_bits(0x10_0000);
        refresh.nonce = 1111;
        cache.insert_unchecked(refresh);
        let slot_after_refresh = cache
            .tokens
            .get(&(*subject.entity_id().as_bytes(), channel))
            .unwrap();
        let refreshed = slot_after_refresh
            .value()
            .iter()
            .find(|t| t.token.scope.bits() == 0x10_0000)
            .expect("scope 0x10_0000 must still be present");
        assert_eq!(
            refreshed.token.nonce, 1111,
            "refresh-of-existing-scope must succeed at cap"
        );
    }

    /// A full cache takes a new token when old ones have expired, and
    /// keeps one that the cache's clock skew still accepts.
    #[test]
    fn a_full_cache_reclaims_expired_slots_for_a_new_token() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate().entity_id().clone();
        let cache = TokenCache::with_clock_skew(60);
        let template =
            PermissionToken::issue(&issuer, subject.clone(), TokenScope::PUBLISH, 0, 3600, 0);
        let now = current_timestamp();
        let fill = |ch: ChannelHash, not_after: u64| {
            let mut t = template.clone();
            t.channel_hash = ch;
            t.not_after = not_after;
            cache
                .tokens
                .insert((*subject.as_bytes(), ch), vec![CachedToken::unverified(t)]);
        };
        let cap = MAX_TOKEN_SLOTS as ChannelHash;
        fill(0, now - 30); // past, but within the skew
        fill(1, now - 120); // past
        for ch in 2..cap {
            fill(ch, now + 3600);
        }
        let held = |ch: ChannelHash| cache.tokens.contains_key(&(*subject.as_bytes(), ch));

        let mut novel = template.clone();
        novel.channel_hash = cap;
        cache.insert_unchecked(novel.clone());
        assert!(held(cap), "the expired slot made room");
        assert!(held(0), "a token `check` still accepts is kept");
        assert!(!held(1));

        // Full of live tokens: refused, and without another walk, which
        // would raise the bound from the kept token's expiry.
        novel.channel_hash = cap + 1;
        cache.insert_unchecked(novel);
        assert!(!held(cap + 1));
        assert_eq!(cache.tokens.len(), MAX_TOKEN_SLOTS);
        assert_eq!(
            cache.earliest_expiry.load(AtomicOrdering::Acquire),
            now - 30
        );
    }

    /// Concurrent novel-key inserts must NOT overshoot
    /// `MAX_TOKEN_SLOTS`. Pre-fix the path was:
    ///
    /// ```ignore
    /// if !contains_key(&key) && len() >= cap { return; }
    /// entry(key).or_default()...
    /// ```
    ///
    /// N threads could all observe `len() < cap` simultaneously and
    /// each go on to `or_default()` a fresh entry — overshoot
    /// proportional to N (bounded only by concurrency, NOT by
    /// `DashMap` shard count as the prior comment claimed). Under a
    /// peer-driven token flood across a multi-core daemon, this
    /// uncaps the cache.
    ///
    /// Prefill the DashMap directly (bypassing the expensive
    /// PermissionToken::issue ed25519-sign + clone pipeline) to
    /// `MAX_TOKEN_SLOTS - SLACK`, then run `THREADS` concurrent
    /// `insert_unchecked` calls each carrying a distinct novel key.
    /// After the dust settles, the cache must hold at most
    /// `MAX_TOKEN_SLOTS` — the slack lets a few inserts succeed
    /// (correct) while the rest must roll back (the gate).
    #[test]
    fn insert_unchecked_does_not_overshoot_under_concurrent_novel_inserts() {
        use std::sync::Arc;
        use std::thread;

        const SLACK: usize = 4;
        const THREADS: usize = 32;

        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let cache = Arc::new(TokenCache::new());

        // Build one template token (one ed25519 sign) and seed
        // `MAX_TOKEN_SLOTS - SLACK` slot keys directly into the
        // backing `DashMap`. We aren't testing what the prefill
        // path does — we're testing the cap gate against a single
        // wave of concurrent novel inserts, so prefill speed
        // matters, not prefill semantics.
        let template = PermissionToken::issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        let prefill = MAX_TOKEN_SLOTS - SLACK;
        for ch in 0u32..prefill as u32 {
            let mut t = template.clone();
            t.channel_hash = ch as ChannelHash;
            cache.tokens.insert(
                (*subject.entity_id().as_bytes(), ch as ChannelHash),
                vec![CachedToken::unverified(t)],
            );
        }
        assert_eq!(cache.tokens.len(), prefill);

        // Each thread inserts a unique novel key (different subject
        // bytes — synthesized directly so we don't pay an ed25519
        // generate per thread). The race is around the gate's
        // len()-check vs entry-insert.
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        let mut handles = Vec::with_capacity(THREADS);
        for tid in 0..THREADS {
            let cache = Arc::clone(&cache);
            let mut novel = template.clone();
            // Synthesize a novel subject by mutating the bytes —
            // identity verification is bypassed by `insert_unchecked`.
            let mut subj_bytes = *subject.entity_id().as_bytes();
            subj_bytes[0] ^= (tid as u8).wrapping_add(1);
            subj_bytes[1] ^= ((tid >> 8) as u8).wrapping_add(1);
            novel.subject = EntityId::from_bytes(subj_bytes);
            novel.channel_hash = (prefill + tid) as ChannelHash;
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                cache.insert_unchecked(novel);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // The strong invariant: NEVER exceed cap. Pre-fix this would
        // overshoot to up to `prefill + THREADS = cap - SLACK + THREADS`.
        let final_len = cache.tokens.len();
        assert!(
            final_len <= MAX_TOKEN_SLOTS,
            "cache overshot cap under concurrent novel inserts: {final_len} > {MAX_TOKEN_SLOTS}",
        );
        // Sanity: at least the prefill survives — concurrent inserts
        // must never remove pre-existing slots.
        assert!(
            final_len >= prefill,
            "prefill leaked: {final_len} < {prefill}",
        );
    }

    // ========================================================================
    // try_issue / delegate must NOT panic on public-only keypair
    // ========================================================================

    /// `try_issue` returns `TokenError::ReadOnly` instead of
    /// panicking when the issuer keypair is public-only (e.g.
    /// post-migration zeroize). FFI bindings route through this
    /// to avoid panic-unwinding across `extern "C"`.
    #[test]
    fn try_issue_returns_read_only_on_public_only_keypair() {
        let full = EntityKeypair::generate();
        // Build a public-only sibling that shares the same entity_id.
        let public_only = EntityKeypair::public_only(full.entity_id().clone());
        assert!(public_only.try_sign(b"x").is_err());

        let subject = EntityKeypair::generate();
        let result = PermissionToken::try_issue(
            &public_only,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        );
        assert!(
            matches!(result, Err(TokenError::ReadOnly)),
            "try_issue must surface public-only keypair as ReadOnly, got {:?}",
            result.map(|_| "Ok"),
        );
    }

    /// `delegate` likewise surfaces a public-only signer as
    /// `TokenError::ReadOnly`. The original `delegate` already
    /// returns `Result`, so no API change was needed — only the
    /// internal `sign` call was switched to `try_sign`.
    #[test]
    fn delegate_returns_read_only_on_public_only_signer() {
        let issuer = EntityKeypair::generate();
        let subject_full = EntityKeypair::generate();
        let target = EntityKeypair::generate();

        let parent = PermissionToken::issue(
            &issuer,
            subject_full.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::DELEGATE),
            0xCAFE,
            3600,
            3,
        );

        // Subject becomes public-only (post-migration zeroize).
        let subject_pub = EntityKeypair::public_only(subject_full.entity_id().clone());
        let result = parent.delegate(
            &subject_pub,
            target.entity_id().clone(),
            TokenScope::PUBLISH,
        );
        assert!(
            matches!(result, Err(TokenError::ReadOnly)),
            "delegate must surface public-only signer as ReadOnly, got {:?}",
            result.map(|_| "Ok"),
        );
    }

    /// `try_issue` succeeds with a full keypair — pins the success
    /// path so a future tightening doesn't accidentally over-reject.
    #[test]
    fn try_issue_succeeds_with_full_keypair() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let token = PermissionToken::try_issue(
            &issuer,
            subject.entity_id().clone(),
            TokenScope::PUBLISH,
            0,
            3600,
            0,
        )
        .expect("try_issue must succeed with a full keypair");
        assert!(token.verify().is_ok());
    }

    /// BUG_AUDIT_2026_11_14 ENR-01: `verify_integrity` accepts an intact
    /// chain whatever the time (an expired one included), while
    /// `verify_authorizes` still refuses it, and integrity still refuses
    /// everything structural: a tampered link, a foreign root, another
    /// channel, a wrong presenter, an overwide window.
    #[test]
    fn verify_integrity_ignores_the_clock_but_nothing_else() {
        let root = EntityKeypair::generate();
        let device = EntityKeypair::generate();
        let channel: ChannelHash = 0x7A11;
        let mut token = PermissionToken::issue(
            &root,
            device.entity_id().clone(),
            TokenScope::SUBSCRIBE,
            channel,
            3600,
            0,
        );
        // Expired a day ago.
        token.resign_window_for_test(&root, 1_000, 1_000 + 3600);
        let chain = TokenChain::single(token.clone());
        let roots = [root.entity_id().clone()];

        assert!(matches!(
            chain.verify_authorizes(
                TokenScope::SUBSCRIBE,
                channel,
                device.entity_id(),
                &roots,
                &RevocationRegistry::new(),
                60,
            ),
            Err(TokenError::Expired)
        ));
        assert!(chain
            .verify_integrity(TokenScope::SUBSCRIBE, channel, device.entity_id(), &roots)
            .is_ok());

        let refuses =
            |chain: &TokenChain, channel: ChannelHash, presenter: &EntityId, roots: &[EntityId]| {
                chain
                    .verify_integrity(TokenScope::SUBSCRIBE, channel, presenter, roots)
                    .is_err()
            };
        assert!(
            refuses(&chain, channel ^ 1, device.entity_id(), &roots),
            "another channel"
        );
        assert!(
            refuses(
                &chain,
                channel,
                EntityKeypair::generate().entity_id(),
                &roots
            ),
            "another presenter"
        );
        assert!(
            refuses(
                &chain,
                channel,
                device.entity_id(),
                &[EntityKeypair::generate().entity_id().clone()]
            ),
            "a foreign root"
        );
        let mut tampered = token.clone();
        tampered.not_after += 1; // not re-signed
        assert!(
            refuses(
                &TokenChain::single(tampered),
                channel,
                device.entity_id(),
                &roots
            ),
            "a bad signature"
        );
        let mut overwide = token;
        overwide.resign_window_for_test(&root, 1_000, 1_000 + MAX_TOKEN_TTL_SECS + 1);
        assert!(
            refuses(
                &TokenChain::single(overwide),
                channel,
                device.entity_id(),
                &roots
            ),
            "an overwide window"
        );
        for (not_before, not_after, label) in [
            (1_000, 1_000, "an empty window"),
            (2_000, 1_000, "an inverted window"),
        ] {
            let mut never_valid = PermissionToken::issue(
                &root,
                device.entity_id().clone(),
                TokenScope::SUBSCRIBE,
                channel,
                3600,
                0,
            );
            never_valid.resign_window_for_test(&root, not_before, not_after);
            assert!(
                refuses(
                    &TokenChain::single(never_valid),
                    channel,
                    device.entity_id(),
                    &roots
                ),
                "{label}"
            );
        }
    }

    /// (perf audit 75) The cache decides a cached token's signature once, and
    /// still checks its window on every lookup.
    #[test]
    fn a_cached_tokens_signature_is_decided_once_and_its_window_every_time() {
        let issuer = EntityKeypair::generate();
        let subject = EntityKeypair::generate();
        let who = subject.entity_id();
        let decided = |cache: &TokenCache, channel: ChannelHash| {
            cache.tokens.get(&(*who.as_bytes(), channel)).expect("slot")[0]
                .signature_ok
                .get()
                .copied()
        };
        let token =
            PermissionToken::issue(&issuer, who.clone(), TokenScope::PUBLISH, 0xAB, 3600, 0);

        // Stored unverified: the first lookup decides, and keeps the answer.
        let cache = TokenCache::new();
        cache.insert_unchecked(token.clone());
        assert_eq!(decided(&cache, 0xAB), None);
        assert_eq!(
            cache
                .candidates_for_action(who, TokenScope::PUBLISH, 0xAB)
                .len(),
            1
        );
        assert_eq!(decided(&cache, 0xAB), Some(true));
        assert!(cache.check(who, TokenScope::PUBLISH, 0xAB).is_ok());

        // Stored through `insert`, which verified it: already decided.
        let verified = TokenCache::new();
        verified.insert(token).expect("valid");
        assert_eq!(decided(&verified, 0xAB), Some(true));

        // A forged token is refused by the first lookup and every later one.
        let mut forged =
            PermissionToken::issue(&issuer, who.clone(), TokenScope::PUBLISH, 0xCD, 3600, 0);
        forged.signature[0] ^= 1;
        cache.insert_unchecked(forged);
        for _ in 0..2 {
            assert!(cache.check(who, TokenScope::PUBLISH, 0xCD).is_err());
            assert!(cache
                .candidates_for_action(who, TokenScope::PUBLISH, 0xCD)
                .is_empty());
            assert!(cache
                .get_for_action(who, TokenScope::PUBLISH, 0xCD)
                .is_none());
        }
        assert_eq!(decided(&cache, 0xCD), Some(false));

        // A correctly signed token past its window is refused although its
        // signature was decided at insert.
        let mut expired =
            PermissionToken::issue(&issuer, who.clone(), TokenScope::PUBLISH, 0xEF, 1, 0);
        expired.not_after = 0;
        expired.signature = issuer.sign(&expired.signed_payload()).to_bytes();
        cache.insert(expired).expect("the signature verifies");
        assert_eq!(decided(&cache, 0xEF), Some(true));
        assert!(cache.check(who, TokenScope::PUBLISH, 0xEF).is_err());
        assert!(cache
            .candidates_for_action(who, TokenScope::PUBLISH, 0xEF)
            .is_empty());
    }
}
