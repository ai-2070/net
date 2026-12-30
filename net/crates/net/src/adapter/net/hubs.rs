// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node on an open mesh says about hubs, in its signed announcement.
//!
//! - **The hubs it is attached to**, as `net.via:<node id>`. A way to a node is
//!   taken from a hub that the receiver did not choose only when the node itself
//!   names that hub. So anybody may run a hub without being trusted: one that
//!   lies cannot draw the traffic of a node that does not use it.
//! - **That it is a hub, and where**, as `net.hub:<entity>@<host:port>`, for
//!   others to find it.
//!
//! Both are tags of the announcement's `node` entry, so neither changes the wire
//! format, and a private mesh sends neither.

use net_wire::cap_part::{EntryKind, Part, PartPayload};

use super::super::behavior::capability_entry::{CapabilityEntry, EntryBody};
use super::super::identity::EntityId;

/// Hubs a node names at most, and that are read from one announcement.
pub(super) const MOST_NAMED: usize = 4;
/// Longest address of a hub: the tag has to fit
/// [`MAX_CAPABILITY_TAG_LEN`](super::super::behavior::fold::MAX_CAPABILITY_TAG_LEN).
pub const MAX_HUB_ADDR: usize = 160;

const VIA: &str = "net.via:";
const HUB: &str = "net.hub:";

/// A hub that announced itself: see [`super::MeshNode::known_hubs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnownHub {
    /// Its identity, which signed the announcement.
    pub entity: EntityId,
    /// Its mesh Noise static public key.
    pub noise_pubkey: [u8; 32],
    /// Where it says it is reached (`host:port`). Nobody has checked this.
    pub addr: String,
}

pub(super) fn via_tag(hub: u64) -> String {
    format!("{VIA}{hub:016x}")
}

pub(super) fn hub_tag(entity: &EntityId, addr: &str) -> String {
    format!("{HUB}{}@{addr}", hex::encode(entity.as_bytes()))
}

/// The hubs that `tags` name.
pub(super) fn named<'a>(tags: impl IntoIterator<Item = &'a str>) -> Vec<u64> {
    let ids = tags.into_iter().filter_map(|tag| tag.strip_prefix(VIA));
    ids.filter_map(|id| u64::from_str_radix(id, 16).ok())
        .take(MOST_NAMED)
        .collect()
}

/// The hubs that the node entry in `part` names. `None` when the part does not
/// hold the whole entry, and so says nothing about them.
pub(super) fn named_in(part: &Part<'_>) -> Option<Vec<u64>> {
    let PartPayload::Records(records) = &part.payload else {
        return None;
    };
    let node = records.iter().find(|r| r.kind == EntryKind::NODE)?;
    let entry = CapabilityEntry::decode(node.kind, node.id, node.body?).ok()?;
    let EntryBody::Node(body) = entry.body else {
        return None;
    };
    Some(named(body.tags.iter().map(String::as_str)))
}

/// Who and where the hub is that `tag` of `node` speaks of.
pub(super) fn claimed(node: u64, tag: &str) -> Option<(EntityId, String)> {
    let (entity, addr) = tag.strip_prefix(HUB)?.split_once('@')?;
    let mut key = [0; 32];
    hex::decode_to_slice(entity, &mut key).ok()?;
    let entity = EntityId::from_bytes(key);
    let whole = entity.node_id() == node && !addr.is_empty() && addr.len() <= MAX_HUB_ADDR;
    whole.then(|| (entity, addr.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_claim_is_read_back_and_only_from_the_hub_itself() {
        let hub = crate::adapter::net::EntityKeypair::generate();
        let tag = hub_tag(hub.entity_id(), "hub.example.org:9000");
        let read = claimed(hub.entity_id().node_id(), &tag);
        let addr = "hub.example.org:9000".to_string();
        assert_eq!(read, Some((hub.entity_id().clone(), addr)));
        assert_eq!(claimed(7, &tag), None);
        assert!(hub_tag(hub.entity_id(), &"a".repeat(MAX_HUB_ADDR)).len() <= 256);
    }

    #[test]
    fn named_hubs_are_few_and_anything_else_is_passed_over() {
        let tags: Vec<String> = (0..9).map(via_tag).collect();
        let others = ["net.via:nothex", "net.hub:1", "software.os=linux"];
        let read = named(others.into_iter().chain(tags.iter().map(String::as_str)));
        assert_eq!(read, [0, 1, 2, 3]);
    }
}
