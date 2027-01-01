// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who sent a request: a deployment that signed it, or somebody with a token.
//!
//! A signed request is taken once. Its nonce is remembered for as long as its
//! timestamp is good, and nothing stamped before the oldest thing that could have
//! been forgotten is taken at all. So a restart does not open the past again, and
//! neither does a clock that is set back. Both together do: nothing remembers over a
//! restart how late it was.

use std::collections::{BTreeSet, HashMap, HashSet};

use parking_lot::Mutex;

use crate::contract::{self, Code, SignedRequest, MAX_AGE_MS, MAX_AHEAD_MS};
use crate::ledger::{workload_id, CredentialId, Ledger};

/// The most nonces remembered for one deployment.
pub const MAX_NONCES: usize = 16_384;

/// The headers that say who sent a request. One that occurs twice has to be
/// refused before this is filled in.
#[derive(Clone, Copy, Debug, Default)]
pub struct Headers<'a> {
    /// [`contract::H_FORWARD`].
    pub forward: Option<&'a str>,
    /// [`contract::H_NONCE`].
    pub nonce: Option<&'a str>,
    /// [`contract::H_DEPLOYMENT`].
    pub deployment: Option<&'a str>,
    /// [`contract::H_TIMESTAMP`].
    pub timestamp: Option<&'a str>,
    /// [`contract::H_SIGNATURE`].
    pub signature: Option<&'a str>,
    /// `authorization`.
    pub authorization: Option<&'a str>,
}

/// Who sent a request. It says nothing yet about what they may do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sender {
    /// The credential to look up in the [`Ledger`].
    pub credential: CredentialId,
    /// The deployment that signed, or none for a token.
    pub deployment: Option<String>,
}

#[derive(Default)]
struct Seen {
    nonces: HashSet<[u8; 16]>,
    by_time: BTreeSet<(u64, [u8; 16])>,
    /// Everything stamped up to here may have been forgotten.
    forgotten: u64,
}

impl Seen {
    fn take(&mut self, timestamp: u64, nonce: [u8; 16], now: u64) -> Result<(), Code> {
        while let Some((stamp, old)) = self.by_time.first().copied() {
            if stamp.saturating_add(MAX_AGE_MS) >= now {
                break;
            }
            self.by_time.remove(&(stamp, old));
            self.nonces.remove(&old);
            self.forgotten = stamp;
        }
        if self.nonces.contains(&nonce) {
            return Err(Code::Replayed);
        }
        if timestamp <= self.forgotten {
            return Err(Code::StaleRequest);
        }
        if self.nonces.len() >= MAX_NONCES {
            return Err(Code::Busy);
        }
        self.nonces.insert(nonce);
        self.by_time.insert((timestamp, nonce));
        Ok(())
    }
}

struct Signer {
    key: [u8; 32],
    seen: Seen,
}

/// The first check of every request.
pub struct Gate {
    forward: [u8; 32],
    /// What a process before this one could have taken was stamped up to here.
    line: u64,
    signers: Mutex<HashMap<String, Signer>>,
}

impl Gate {
    /// A gate for the forward with this key, started at `started`, Unix milliseconds.
    pub fn new(forward: [u8; 32], started: u64) -> Self {
        Self {
            forward,
            line: started.saturating_add(MAX_AHEAD_MS),
            signers: Mutex::new(HashMap::new()),
        }
    }

    /// Let the deployment `label` sign with `key`.
    pub fn add(&self, label: &str, key: [u8; 32]) {
        let seen = Seen::default();
        self.signers
            .lock()
            .insert(label.to_string(), Signer { key, seen });
    }

    /// The nonce, which the reply is bound to. Read it first: a refusal is signed too.
    pub fn nonce(headers: &Headers<'_>) -> Result<[u8; 16], Code> {
        contract::hex_bytes(headers.nonce.ok_or(Code::Malformed)?)
    }

    /// Who claims to have sent this, as far as it can be told before the body is there:
    /// a token that exists, or a deployment whose signature has yet to be checked.
    pub fn claimed(&self, headers: &Headers<'_>, ledger: &Ledger) -> Result<String, Code> {
        if headers.forward.map(contract::key) != Some(Ok(self.forward)) {
            return Err(Code::WrongForward);
        }
        match (headers.authorization, headers.deployment) {
            (Some(header), None) => {
                let token = header
                    .strip_prefix("Bearer ")
                    .ok_or(Code::Unauthenticated)?;
                let id = ledger.read_token(token)?;
                // No label looks like this.
                ledger
                    .knows(&id)
                    .then(|| format!("token {id}"))
                    .ok_or(Code::Unauthenticated)
            }
            (None, Some(label)) if self.signers.lock().contains_key(label) => Ok(label.to_string()),
            _ => Err(Code::Unauthenticated),
        }
    }

    /// Find out who sent this.
    pub fn check(
        &self,
        headers: &Headers<'_>,
        method: &str,
        path: &str,
        body: &[u8],
        ledger: &Ledger,
        now: u64,
    ) -> Result<Sender, Code> {
        if headers.forward.map(contract::key) != Some(Ok(self.forward)) {
            return Err(Code::WrongForward);
        }
        let nonce = Self::nonce(headers)?;
        match (headers.authorization, headers.deployment) {
            (Some(header), None) => {
                let token = header
                    .strip_prefix("Bearer ")
                    .ok_or(Code::Unauthenticated)?;
                Ok(Sender {
                    credential: ledger.read_token(token)?,
                    deployment: None,
                })
            }
            (None, Some(label)) => {
                let credential = self.signed(headers, label, method, path, body, &nonce, now)?;
                Ok(Sender {
                    credential,
                    deployment: Some(label.to_string()),
                })
            }
            _ => Err(Code::Unauthenticated),
        }
    }

    #[allow(clippy::too_many_arguments)] // Every one is part of what was signed.
    fn signed(
        &self,
        headers: &Headers<'_>,
        label: &str,
        method: &str,
        path: &str,
        body: &[u8],
        nonce: &[u8; 16],
        now: u64,
    ) -> Result<CredentialId, Code> {
        let stamp = headers.timestamp.ok_or(Code::Malformed)?;
        // Digits only: `parse` would take a sign, too.
        if stamp.len() > 16 || !stamp.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Code::Malformed);
        }
        let timestamp: u64 = stamp.parse().map_err(|_| Code::Malformed)?;
        let signature = headers.signature.ok_or(Code::Unauthenticated)?;
        let key = self
            .signers
            .lock()
            .get(label)
            .map(|s| s.key)
            .ok_or(Code::Unauthenticated)?;
        let request = SignedRequest {
            forward: &self.forward,
            deployment: label,
            method,
            path,
            timestamp,
            nonce,
            body,
        };
        if !contract::verify(&key, &request.transcript(), signature) {
            return Err(Code::Unauthenticated);
        }
        if !contract::is_fresh(timestamp, now) {
            return Err(Code::StaleRequest);
        }
        if timestamp <= self.line || now <= self.line {
            return Err(Code::Restarting);
        }
        let mut signers = self.signers.lock();
        let signer = signers.get_mut(label).ok_or(Code::Unauthenticated)?;
        if signer.key != key {
            return Err(Code::Unauthenticated);
        }
        signer.seen.take(timestamp, *nonce, now)?;
        Ok(workload_id(&key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 10_000_000;

    #[test]
    fn a_nonce_is_remembered_while_its_stamp_is_good() {
        let mut seen = Seen::default();
        let latest = NOW + MAX_AHEAD_MS;
        seen.take(latest, [1; 16], NOW).unwrap();
        for now in [NOW, latest, latest + MAX_AGE_MS] {
            assert_eq!(seen.take(latest, [1; 16], now), Err(Code::Replayed));
        }
        // Forgotten, and then the clock is set back.
        seen.take(latest + 40_000, [2; 16], latest + 40_000)
            .unwrap();
        assert_eq!(seen.nonces.len(), 1);
        assert_eq!(seen.take(latest, [1; 16], NOW), Err(Code::StaleRequest));
    }

    #[test]
    fn a_full_memory_refuses_and_never_forgets_early() {
        let mut seen = Seen::default();
        for i in 0..MAX_NONCES as u128 {
            seen.take(NOW, i.to_le_bytes(), NOW).unwrap();
        }
        assert_eq!(seen.take(NOW, [0xff; 16], NOW), Err(Code::Busy));
        assert_eq!(seen.take(NOW, [0; 16], NOW), Err(Code::Replayed));
        let later = NOW + MAX_AGE_MS + 1;
        seen.take(later, [0xff; 16], later).unwrap();
        assert_eq!((seen.nonces.len(), seen.by_time.len()), (1, 1));
    }
}
