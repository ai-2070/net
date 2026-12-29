//! Which signed org credentials this node has already verified.
//!
//! A provider used to check five signatures for every protected call: its own
//! certificate twice, the caller's membership and dispatcher grant, and the
//! caller's signature over the call. Only the last is new with each call. The
//! others are the same bytes every time, and a signature that verified once
//! always will.
//!
//! An entry says that and nothing more. Whether a credential is inside its
//! validity window, above its revocation floor and not withdrawn is checked on
//! every call, known or not, so nothing here has to be dropped when a
//! credential expires or is revoked.

use std::collections::HashSet;

use parking_lot::Mutex;

use super::org::OrgMembershipCert;
use super::org_grant::{OrgCapabilityGrant, OrgDispatcherGrant};

/// Entries in each of the two generations.
const GENERATION: usize = 4096;

/// blake3 over everything a credential's verification reads: its signing
/// input, which starts with the domain of its type and has a fixed length for
/// it, and its signature.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) struct CredentialKey([u8; 32]);

impl CredentialKey {
    pub(crate) fn of_certificate(cert: &OrgMembershipCert) -> Self {
        let mut hasher = blake3::Hasher::new();
        cert.hash_signed(&mut hasher);
        Self(hasher.finalize().into())
    }

    /// The credentials a caller sends with a call, as one.
    pub(crate) fn of_caller(
        membership: &OrgMembershipCert,
        dispatcher: &OrgDispatcherGrant,
        grant: Option<&OrgCapabilityGrant>,
    ) -> Self {
        let mut hasher = blake3::Hasher::new();
        membership.hash_signed(&mut hasher);
        dispatcher.hash_signed(&mut hasher);
        if let Some(grant) = grant {
            grant.hash_signed(&mut hasher);
        }
        Self(hasher.finalize().into())
    }
}

/// The keys of verified credentials, bounded: a full generation replaces the
/// one before it, and a key found in the older moves to the newer, so what is
/// in use stays.
#[derive(Default)]
pub struct VerifiedCredentials(Mutex<Generations>);

#[derive(Default)]
struct Generations {
    newer: HashSet<CredentialKey>,
    older: HashSet<CredentialKey>,
}

impl Generations {
    fn insert(&mut self, key: CredentialKey) {
        if self.newer.len() >= GENERATION {
            self.older = std::mem::take(&mut self.newer);
        }
        self.newer.insert(key);
    }
}

impl VerifiedCredentials {
    /// Whether every signature under `key` has verified here.
    pub(crate) fn knows(&self, key: &CredentialKey) -> bool {
        let mut known = self.0.lock();
        if known.newer.contains(key) {
            return true;
        }
        let older = known.older.remove(key);
        if older {
            known.insert(*key);
        }
        older
    }

    /// Record that every signature under `key` has verified. Only for a caller
    /// that has just verified them all.
    pub(crate) fn remember(&self, key: CredentialKey) {
        self.0.lock().insert(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: usize) -> CredentialKey {
        CredentialKey(*blake3::hash(&n.to_le_bytes()).as_bytes())
    }

    /// Any number of credentials leaves at most two generations, and one that
    /// is in use is never among those dropped.
    #[test]
    fn it_is_bounded_and_keeps_what_is_used() {
        let known = VerifiedCredentials::default();
        known.remember(key(0));
        for n in 1..GENERATION * 5 {
            known.remember(key(n));
            assert!(known.knows(&key(0)), "dropped after {n} others");
        }
        assert!(!known.knows(&key(1)), "an unused one goes");
        let state = known.0.lock();
        assert!(state.newer.len() <= GENERATION && state.older.len() <= GENERATION);
    }
}
