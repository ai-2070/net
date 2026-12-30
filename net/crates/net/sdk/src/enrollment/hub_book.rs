// SPDX-License-Identifier: MIT OR Apache-2.0
//! The hubs a node remembers beside those its descriptor lists.
//!
//! Anybody may run a hub, and hubs announce where they are. A node that writes
//! them down stays on its mesh when the listed hubs are gone. Nobody checks what
//! a hub says of itself, so the order protects against somebody who announces
//! many: first the hubs the user named, then the listed ones, then those this
//! node has been attached to, the longest known first.
//!
//! The book is a plain file beside the join. It holds nothing secret, and a node
//! that loses it starts again from the descriptor.

use std::path::{Path, PathBuf};

use net::adapter::net::KnownHub;
use serde::{Deserialize, Serialize};

use super::descriptor::HubContact;
use super::invite::EnrollmentEndpoint;
use crate::identity::EntityId;

const FILE: &str = "known-hubs.json";
/// Hubs remembered at most.
const MOST: usize = 64;
/// New ones written down at a time.
const NEW_AT_ONCE: usize = 4;
/// How long one that was never tried keeps its place when others want it.
/// Without this, whoever fills the book first keeps out all that come later, and
/// a node that stays attached tries none.
const KEPT_FOR: u64 = 600;
/// Until a hub is tried again after a round in which none answered.
const AFTER_NONE: u64 = 30;
/// Attempts after which a hub is forgotten: one that never answered, and one
/// that once did.
const FORGET_UNREACHED: u32 = 3;
const FORGET_REACHED: u32 = 30;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Entry {
    entity: [u8; 32],
    noise_pubkey: [u8; 32],
    #[serde(default)]
    addr: Option<String>,
    #[serde(default)]
    relay: Option<String>,
    /// First heard of (Unix seconds).
    since: u64,
    /// Last attached to; 0 for never.
    #[serde(default)]
    reached: u64,
    /// Failed attempts since.
    #[serde(default)]
    failed: u32,
    /// Named by the user.
    #[serde(default)]
    by_hand: bool,
    #[serde(skip)]
    retry_at: u64,
}

impl Entry {
    fn new(hub: &HubContact, now: u64) -> Self {
        let text = |e: &Option<EnrollmentEndpoint>| e.as_ref().map(|e| e.as_str().to_string());
        Self {
            entity: *hub.entity.as_bytes(),
            noise_pubkey: hub.noise_pubkey,
            addr: text(&hub.endpoint),
            relay: text(&hub.relay),
            since: now,
            reached: 0,
            failed: 0,
            by_hand: false,
            retry_at: 0,
        }
    }

    fn contact(&self) -> Option<HubContact> {
        let endpoint = |text: &Option<String>| match text {
            Some(text) => EnrollmentEndpoint::parse(text).ok().map(Some),
            None => Some(None),
        };
        let hub = HubContact {
            entity: EntityId::from_bytes(self.entity),
            noise_pubkey: self.noise_pubkey,
            endpoint: endpoint(&self.addr)?,
            relay: endpoint(&self.relay)?,
        };
        (hub.endpoint.is_some() || hub.relay.is_some()).then_some(hub)
    }
}

/// See the module docs.
#[derive(Debug)]
pub(super) struct HubBook {
    path: PathBuf,
    /// Picks among new hubs, so that nobody can choose a key that comes first.
    salt: [u8; 32],
    hubs: Vec<Entry>,
}

impl HubBook {
    /// The book in `dir`: empty when there is none, or none that can be read.
    pub(super) fn open(dir: &Path) -> Self {
        let path = dir.join(FILE);
        let read = std::fs::read(&path).ok();
        let read: Option<Vec<Entry>> = read.and_then(|b| serde_json::from_slice(&b).ok());
        let mut hubs = read.unwrap_or_default();
        hubs.retain(|hub| hub.contact().is_some());
        hubs.truncate(MOST);
        let mut salt = [0; 32];
        // Without randomness the pick is only predictable.
        let _ = getrandom::fill(&mut salt);
        Self { path, salt, hubs }
    }

    pub(super) fn len(&self) -> usize {
        self.hubs.len()
    }

    /// The user named `hub`. It comes first, and is not forgotten.
    pub(super) fn name(&mut self, hub: &HubContact, now: u64) -> std::io::Result<()> {
        let mut entry = Entry::new(hub, now);
        entry.by_hand = true;
        self.hubs.retain(|held| held.entity != entry.entity);
        self.hubs.insert(0, entry);
        self.save()
    }

    /// Write down which hubs announced themselves, without `own` and `listed`.
    pub(super) fn note(
        &mut self,
        found: &[KnownHub],
        own: &EntityId,
        listed: &[HubContact],
        now: u64,
    ) {
        let mut changed = false;
        let mut new = Vec::new();
        for hub in found {
            if hub.entity == *own || listed.iter().any(|l| l.entity == hub.entity) {
                continue;
            }
            let Ok(endpoint) = EnrollmentEndpoint::parse(&hub.addr) else {
                continue;
            };
            let entry = Entry::new(
                &HubContact {
                    entity: hub.entity.clone(),
                    noise_pubkey: hub.noise_pubkey,
                    endpoint: Some(endpoint),
                    relay: None,
                },
                now,
            );
            match self.hubs.iter_mut().find(|h| h.entity == entry.entity) {
                Some(held) if held.by_hand => {}
                Some(held) => {
                    let moved =
                        (&held.addr, &held.noise_pubkey) != (&entry.addr, &entry.noise_pubkey);
                    if moved {
                        held.addr = entry.addr;
                        held.noise_pubkey = entry.noise_pubkey;
                        held.retry_at = 0;
                        changed = true;
                    }
                }
                None => new.push(entry),
            }
        }
        let salt = self.salt;
        new.sort_by_key(|hub| *blake3::keyed_hash(&salt, &hub.entity).as_bytes());
        let room = MOST.saturating_sub(self.hubs.len());
        for _ in room..new.len().min(NEW_AT_ONCE) {
            let unproven = self.hubs.iter().enumerate().filter(|(_, hub)| {
                !hub.by_hand && hub.reached == 0 && now.saturating_sub(hub.since) >= KEPT_FOR
            });
            let Some((oldest, _)) = unproven.min_by_key(|(_, hub)| hub.since) else {
                break;
            };
            self.hubs.remove(oldest);
        }
        let room = MOST.saturating_sub(self.hubs.len()).min(NEW_AT_ONCE);
        changed |= room > 0 && !new.is_empty();
        self.hubs.extend(new.into_iter().take(room));
        if changed {
            self.keep();
        }
    }

    /// The remembered hubs in the order to try them: those the user named, and
    /// the others.
    pub(super) fn ranked(&self) -> (Vec<HubContact>, Vec<HubContact>) {
        let mut hubs: Vec<&Entry> = self.hubs.iter().collect();
        hubs.sort_by_key(|hub| (hub.reached == 0, hub.since));
        let (named, others): (Vec<&Entry>, Vec<&Entry>) =
            hubs.into_iter().partition(|hub| hub.by_hand);
        let contacts = |of: Vec<&Entry>| of.into_iter().filter_map(Entry::contact).collect();
        (contacts(named), contacts(others))
    }

    /// Whether enough time has passed since `hub` last failed.
    pub(super) fn is_due(&self, hub: &HubContact, now: u64) -> bool {
        self.held(hub).is_none_or(|entry| entry.retry_at <= now)
    }

    /// How the attempts of one round ended. When no hub answered and nothing
    /// else says that this node is `online`, it probably is not, and that is
    /// held against none of them.
    pub(super) fn round(&mut self, results: &[(HubContact, bool)], online: bool, now: u64) {
        let online = online || results.iter().any(|(_, attached)| *attached);
        for (hub, attached) in results {
            if online {
                self.tried(hub, *attached, now);
            } else if let Some(entry) = self.entry(hub) {
                entry.retry_at = now + AFTER_NONE;
            }
        }
    }

    fn entry(&mut self, hub: &HubContact) -> Option<&mut Entry> {
        let id = hub.entity.as_bytes();
        self.hubs.iter_mut().find(|h| h.entity == *id)
    }

    /// How an attempt to attach to `hub` ended.
    fn tried(&mut self, hub: &HubContact, attached: bool, now: u64) {
        let Some(entry) = self.entry(hub) else {
            return;
        };
        if attached {
            entry.reached = now;
            entry.failed = 0;
            entry.retry_at = 0;
        } else {
            entry.failed = entry.failed.saturating_add(1);
            // 10 s after the first failure, and about 10 minutes at most.
            entry.retry_at = now + (5 << entry.failed.min(7));
        }
        self.hubs.retain(|hub| {
            let patience = match hub.reached {
                0 => FORGET_UNREACHED,
                _ => FORGET_REACHED,
            };
            hub.by_hand || hub.failed < patience
        });
        self.keep();
    }

    fn held(&self, hub: &HubContact) -> Option<&Entry> {
        let id = hub.entity.as_bytes();
        self.hubs.iter().find(|h| h.entity == *id)
    }

    /// Save it if that works. The node runs on without: it still has the hubs in
    /// memory, and saves them at the next change.
    fn keep(&self) {
        let _ = self.save();
    }

    fn save(&self) -> std::io::Result<()> {
        let text = serde_json::to_vec_pretty(&self.hubs)?;
        let new = self.path.with_extension("json.new");
        std::fs::write(&new, text)?;
        std::fs::rename(&new, &self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Identity;

    fn hub(n: u8) -> KnownHub {
        KnownHub {
            entity: Identity::from_seed([n; 32]).entity_id().clone(),
            noise_pubkey: [n; 32],
            addr: format!("192.0.2.{n}:9000"),
        }
    }

    fn contact(n: u8) -> HubContact {
        HubContact {
            entity: hub(n).entity,
            noise_pubkey: [n; 32],
            endpoint: Some(EnrollmentEndpoint::parse(&hub(n).addr).unwrap()),
            relay: None,
        }
    }

    #[test]
    fn many_new_hubs_come_after_the_one_that_works_and_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let own = hub(200).entity;
        let mut book = HubBook::open(dir.path());
        book.note(&[hub(1), hub(200), hub(201)], &own, &[contact(201)], 10);
        assert_eq!(book.len(), 1, "neither itself nor a listed one");
        book.tried(&contact(1), true, 11);
        let flood: Vec<_> = (2..200).map(hub).collect();
        book.note(&flood, &own, &[], 12);
        assert_eq!(book.len(), 1 + NEW_AT_ONCE);
        for now in 13..100 {
            book.note(&flood, &own, &[], now);
        }
        assert_eq!(book.len(), MOST);
        // One that comes after them finds a place in time, and the one that
        // works keeps its own.
        book.note(&[hub(251)], &own, &[], 13 + KEPT_FOR);
        assert!(book.held(&contact(251)).is_some() && book.held(&contact(1)).is_some());
        assert_eq!(book.len(), MOST);
        book.name(&contact(250), 200).unwrap();

        let book = HubBook::open(dir.path());
        let (named, others) = book.ranked();
        assert_eq!(named, [contact(250)]);
        assert_eq!(others[0], contact(1));
    }

    #[test]
    fn a_hub_that_never_answers_is_forgotten_and_one_that_moves_is_followed() {
        let dir = tempfile::tempdir().unwrap();
        let own = hub(200).entity;
        let mut book = HubBook::open(dir.path());
        book.note(&[hub(1), hub(2)], &own, &[], 10);
        book.tried(&contact(2), true, 10);
        for now in 0..FORGET_UNREACHED {
            book.tried(&contact(1), false, u64::from(now));
            book.tried(&contact(2), false, u64::from(now));
        }
        assert_eq!(book.ranked().1, [contact(2)]);
        assert!(!book.is_due(&contact(2), 10) && book.is_due(&contact(2), 1_000));
        let mut moved = hub(2);
        moved.addr = "192.0.2.99:1".into();
        book.note(&[moved], &own, &[], 20);
        let at = book.ranked().1[0].endpoint.clone().unwrap();
        assert_eq!(at.as_str(), "192.0.2.99:1");
        assert!(book.is_due(&contact(2), 20));
    }

    #[test]
    fn a_node_that_is_offline_forgets_no_hub() {
        let dir = tempfile::tempdir().unwrap();
        let own = hub(200).entity;
        let mut book = HubBook::open(dir.path());
        book.note(&[hub(1), hub(2)], &own, &[], 10);
        let none = [(contact(1), false), (contact(2), false)];
        for now in 0..100 {
            book.round(&none, false, 100 * now);
        }
        assert_eq!(book.len(), 2);
        assert!(
            !book.is_due(&contact(1), 9_901),
            "nor calls it all the time"
        );
        // One that does not answer while another does is gone in the end.
        for now in 0..u64::from(FORGET_UNREACHED) {
            book.round(&[none[0].clone(), (contact(2), true)], false, now);
        }
        assert_eq!(book.ranked().1, [contact(2)]);
        for now in 0..u64::from(FORGET_REACHED) {
            book.round(&none[1..], true, now);
        }
        assert_eq!(book.len(), 0, "this node is online by other means");
    }

    #[test]
    fn a_book_that_cannot_be_read_is_an_empty_one() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(FILE), b"{not json").unwrap();
        assert_eq!(HubBook::open(dir.path()).len(), 0);
    }
}
