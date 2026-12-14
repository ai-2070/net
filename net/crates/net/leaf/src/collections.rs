//! The leaf's map and set types.
//!
//! By default [`Map`] and [`Set`] are `std`'s `HashMap` and `HashSet`.
//! With the `compact-collections` feature they are [`VecMap`] and
//! [`VecSet`]: a `Vec` of entries searched linearly. [`PeerMap`] and
//! [`PeerSet`] are `std`'s hashed types under every feature set.
//!
//! **Why.** Every distinct `HashMap<K, V>` monomorphizes its own copy of
//! hashbrown's probe, insert and rehash code, plus SipHash. The leaf has
//! ~20 such tables, which is a measurable share of a flash-constrained
//! firmware image (ESP32). A `Vec` of pairs compiles to a fraction of
//! that per instantiation.
//!
//! **The trade.** Lookups are O(n), so a table may be [`Map`]/[`Set`]
//! only if a remote peer cannot grow it cheaply. Each table is in one
//! of three classes:
//!
//! - **Protocol-capped** — [`Map`]: the reassembler's open and completed
//!   groups (8 each, `frame`), the caller's unary and streaming call
//!   tables (256 in flight, `rpc`, `rpc_stream`).
//! - **Locally driven, or one entry per peer session** — [`Map`]/[`Set`]:
//!   the session table, in-flight and provisional handshakes, retry
//!   episodes and loss reports, the per-peer RTC addresses and relays,
//!   pending membership requests, this leaf's own stream and channel
//!   registrations, reply subscriptions and carriers, served carriers,
//!   the send-failed latch, the served services and handlers, and the
//!   server's admission reservations (an entry lives only inside one
//!   synchronous admission). A peer adds one of these only by running a Noise
//!   handshake, and each holds or belongs to a whole session (~11 KiB
//!   of heap), so a device's heap stops them at a few dozen entries.
//! - **Peer-growable at per-message cost** — [`PeerMap`]/[`PeerSet`],
//!   hashed whatever the feature: everything keyed by a stream id the
//!   peer picks (`LeafNode`'s receive cursors, credit and ack
//!   watermarks, and receive-failed latch), the channels a peer
//!   subscribed to (its reply channel names an origin it chooses), and
//!   the server's live calls (an admitted caller opens as many as it
//!   likes). As a `Vec` each new key scans every existing one: O(n²)
//!   until the heap is gone, paid by every legitimate packet too.
//!   The org replay window (`org/replay.rs`) and signal de-duplication
//!   (`signal.rs`) are peer-growable as well and use `std`'s types
//!   directly.
//!
//! The API is the subset of `HashMap`/`HashSet` the leaf uses, with the
//! same signatures, so call sites compile unchanged against either
//! choice. Iteration order is unspecified for both, exactly as for the
//! std types: nothing may depend on it.

#[cfg(not(feature = "compact-collections"))]
pub use std::collections::{HashMap as Map, HashSet as Set};

#[cfg(feature = "compact-collections")]
pub use self::{VecMap as Map, VecSet as Set};

/// A table a remote peer can grow at per-message cost: `std`'s
/// `HashMap` whatever the features. See the module docs.
pub type PeerMap<K, V> = std::collections::HashMap<K, V>;

/// A set a remote peer can grow at per-message cost: `std`'s
/// `HashSet` whatever the features. See the module docs.
pub type PeerSet<K> = std::collections::HashSet<K>;

use core::borrow::Borrow;

/// A map backed by an unordered `Vec<(K, V)>`.
#[derive(Clone, Debug)]
pub struct VecMap<K, V> {
    items: Vec<(K, V)>,
}

impl<K, V> Default for VecMap<K, V> {
    fn default() -> Self {
        Self { items: Vec::new() }
    }
}

impl<K, V> VecMap<K, V> {
    /// An empty map.
    pub const fn new() -> Self {
        Self { items: Vec::new() }
    }

    /// The number of entries.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether the map is empty.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Remove every entry.
    pub fn clear(&mut self) {
        self.items.clear();
    }

    /// Iterate `(&K, &V)`.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.items.iter().map(|(k, v)| (k, v))
    }

    /// Iterate `(&K, &mut V)`.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut V)> {
        self.items.iter_mut().map(|(k, v)| (&*k, v))
    }

    /// Iterate the keys.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.items.iter().map(|(k, _)| k)
    }

    /// Iterate the values.
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.items.iter().map(|(_, v)| v)
    }

    /// Iterate the values mutably.
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.items.iter_mut().map(|(_, v)| v)
    }

    /// Take every entry out.
    pub fn drain(&mut self) -> impl Iterator<Item = (K, V)> + '_ {
        self.items.drain(..)
    }

    /// Keep only the entries `f` accepts.
    pub fn retain(&mut self, mut f: impl FnMut(&K, &mut V) -> bool) {
        self.items.retain_mut(|(k, v)| f(k, v));
    }
}

impl<K: Eq, V> VecMap<K, V> {
    fn position<Q>(&self, key: &Q) -> Option<usize>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.items.iter().position(|(k, _)| k.borrow() == key)
    }

    /// The value for `key`.
    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.position(key).map(|i| &self.items[i].1)
    }

    /// The value for `key`, mutably.
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.position(key).map(|i| &mut self.items[i].1)
    }

    /// Whether `key` is present.
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.position(key).is_some()
    }

    /// Insert, returning the value `key` previously held.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self.position(&key) {
            Some(i) => Some(core::mem::replace(&mut self.items[i].1, value)),
            None => {
                self.items.push((key, value));
                None
            }
        }
    }

    /// Remove `key`, returning its value.
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.position(key).map(|i| self.items.swap_remove(i).1)
    }

    /// Remove `key`, returning the entry.
    pub fn remove_entry<Q>(&mut self, key: &Q) -> Option<(K, V)>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.position(key).map(|i| self.items.swap_remove(i))
    }

    /// The entry for `key`.
    pub fn entry(&mut self, key: K) -> Entry<'_, K, V> {
        match self.position(&key) {
            Some(index) => Entry::Occupied(OccupiedEntry { map: self, index }),
            None => Entry::Vacant(VacantEntry { map: self, key }),
        }
    }
}

impl<K: Eq, V> FromIterator<(K, V)> for VecMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        let mut map = Self::new();
        map.extend(iter);
        map
    }
}

impl<K: Eq, V> Extend<(K, V)> for VecMap<K, V> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, iter: I) {
        for (k, v) in iter {
            self.insert(k, v);
        }
    }
}

/// `HashMap::entry`'s result, for [`VecMap`].
pub enum Entry<'a, K, V> {
    /// The key is present.
    Occupied(OccupiedEntry<'a, K, V>),
    /// The key is absent.
    Vacant(VacantEntry<'a, K, V>),
}

/// A present entry.
pub struct OccupiedEntry<'a, K, V> {
    map: &'a mut VecMap<K, V>,
    index: usize,
}

/// An absent entry.
pub struct VacantEntry<'a, K, V> {
    map: &'a mut VecMap<K, V>,
    key: K,
}

impl<'a, K, V> Entry<'a, K, V> {
    /// The value, inserting `default` if absent.
    pub fn or_insert(self, default: V) -> &'a mut V {
        self.or_insert_with(|| default)
    }

    /// The value, inserting `f()` if absent.
    pub fn or_insert_with(self, f: impl FnOnce() -> V) -> &'a mut V {
        match self {
            Entry::Occupied(o) => o.into_mut(),
            Entry::Vacant(v) => v.insert(f()),
        }
    }

    /// The value, inserting `V::default()` if absent.
    pub fn or_default(self) -> &'a mut V
    where
        V: Default,
    {
        self.or_insert_with(V::default)
    }

    /// Apply `f` to a present value.
    pub fn and_modify(mut self, f: impl FnOnce(&mut V)) -> Self {
        if let Entry::Occupied(o) = &mut self {
            f(o.get_mut());
        }
        self
    }
}

impl<'a, K, V> OccupiedEntry<'a, K, V> {
    /// The key.
    pub fn key(&self) -> &K {
        &self.map.items[self.index].0
    }

    /// The value.
    pub fn get(&self) -> &V {
        &self.map.items[self.index].1
    }

    /// The value, mutably.
    pub fn get_mut(&mut self) -> &mut V {
        &mut self.map.items[self.index].1
    }

    /// The value, for the map's lifetime.
    pub fn into_mut(self) -> &'a mut V {
        &mut self.map.items[self.index].1
    }

    /// Replace the value, returning the old one.
    pub fn insert(&mut self, value: V) -> V {
        core::mem::replace(self.get_mut(), value)
    }

    /// Remove the entry, returning its value.
    pub fn remove(self) -> V {
        self.map.items.swap_remove(self.index).1
    }
}

impl<'a, K, V> VacantEntry<'a, K, V> {
    /// The key.
    pub fn key(&self) -> &K {
        &self.key
    }

    /// Insert `value`, returning it.
    pub fn insert(self, value: V) -> &'a mut V {
        self.map.items.push((self.key, value));
        let last = self.map.items.len() - 1;
        &mut self.map.items[last].1
    }
}

/// A set backed by an unordered `Vec<K>`.
#[derive(Clone, Debug)]
pub struct VecSet<K> {
    items: Vec<K>,
}

impl<K> Default for VecSet<K> {
    fn default() -> Self {
        Self { items: Vec::new() }
    }
}

impl<K> VecSet<K> {
    /// An empty set.
    pub const fn new() -> Self {
        Self { items: Vec::new() }
    }

    /// The number of members.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Remove every member.
    pub fn clear(&mut self) {
        self.items.clear();
    }

    /// Iterate the members.
    pub fn iter(&self) -> impl Iterator<Item = &K> {
        self.items.iter()
    }

    /// Keep only the members `f` accepts.
    pub fn retain(&mut self, mut f: impl FnMut(&K) -> bool) {
        self.items.retain(|k| f(k));
    }

    /// Take every member out.
    pub fn drain(&mut self) -> impl Iterator<Item = K> + '_ {
        self.items.drain(..)
    }
}

impl<K: Eq> VecSet<K> {
    /// Whether `key` is a member.
    pub fn contains<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.items.iter().any(|k| k.borrow() == key)
    }

    /// Add `key`; `false` if it was already a member.
    pub fn insert(&mut self, key: K) -> bool {
        if self.contains(&key) {
            return false;
        }
        self.items.push(key);
        true
    }

    /// Remove `key`; `false` if it was not a member.
    pub fn remove<Q>(&mut self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        match self.items.iter().position(|k| k.borrow() == key) {
            Some(i) => {
                self.items.swap_remove(i);
                true
            }
            None => false,
        }
    }
}

impl<K: Eq> FromIterator<K> for VecSet<K> {
    fn from_iter<I: IntoIterator<Item = K>>(iter: I) -> Self {
        let mut set = Self::new();
        set.extend(iter);
        set
    }
}

impl<K: Eq> Extend<K> for VecSet<K> {
    fn extend<I: IntoIterator<Item = K>>(&mut self, iter: I) {
        for k in iter {
            self.insert(k);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_matches_hashmap_semantics() {
        let mut m = VecMap::new();
        assert_eq!(m.insert(1u64, "a"), None);
        assert_eq!(m.insert(2, "b"), None);
        assert_eq!(m.insert(1, "c"), Some("a"));
        assert_eq!(m.len(), 2);
        assert_eq!(m.get(&1), Some(&"c"));
        assert!(m.contains_key(&2));
        assert_eq!(m.remove(&2), Some("b"));
        assert_eq!(m.remove(&2), None);
        *m.entry(3).or_insert("x") = "y";
        assert_eq!(m.get(&3), Some(&"y"));
        m.entry(3).and_modify(|v| *v = "z").or_insert("never");
        assert_eq!(m.get(&3), Some(&"z"));
        m.retain(|k, _| *k != 1);
        assert_eq!(m.keys().copied().collect::<Vec<_>>(), vec![3]);
        match m.entry(3) {
            Entry::Occupied(o) => assert_eq!(o.remove(), "z"),
            Entry::Vacant(_) => unreachable!(),
        }
        assert!(m.is_empty());
    }

    #[test]
    fn set_matches_hashset_semantics() {
        let mut s = VecSet::new();
        assert!(s.insert((1u64, 2u64)));
        assert!(!s.insert((1, 2)));
        assert!(s.contains(&(1, 2)));
        assert!(s.remove(&(1, 2)));
        assert!(!s.remove(&(1, 2)));
        assert!(s.is_empty());
    }

    #[test]
    fn borrowed_string_keys_look_up() {
        let mut m: VecMap<String, u8> = VecMap::new();
        m.insert("svc".to_string(), 1);
        assert_eq!(m.get("svc"), Some(&1));
        assert_eq!(m.remove("svc"), Some(1));
    }
}
