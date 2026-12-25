//! What a node allows for daemons whose snapshot is larger than
//! [`MAX_SNAPSHOT_SIZE`] (`docs/internal/plans/LARGE_DAEMON_MIGRATION_PLAN.md`).

use std::path::PathBuf;
use std::sync::Arc;

use parking_lot::RwLock;

use super::migration::MigrationError;
use super::orchestrator::MAX_SNAPSHOT_SIZE;

/// The most that [`MigrationLimits::max_snapshot_bytes`] may be: what a
/// `StateSnapshot` can hold.
pub const MAX_LARGE_SNAPSHOT_SIZE: u64 = 4 << 30;

/// The start of the tag by which a node announces the largest snapshot it
/// accepts, in bytes. A node without it accepts [`MAX_SNAPSHOT_SIZE`].
pub(crate) const MAX_SNAPSHOT_TAG_PREFIX: &str = "net.compute.max_snapshot@";

const SMALL: u64 = MAX_SNAPSHOT_SIZE as u64;

/// How large a daemon this node lets move, and what it spends on that.
///
/// The defaults are what every version accepts. A larger limit is for the
/// operator of the target to set, and needs the `dataforts` feature and
/// [`Self::chunk_dir`] on the source and on the target.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MigrationLimits {
    /// The largest encoded snapshot this node accepts: 64 MiB, the default, to
    /// 4 GiB.
    pub max_snapshot_bytes: u64,
    /// The most that the large snapshots on their way to this node may add up
    /// to. `None`, the default, is as much as one of them.
    pub max_inflight_bytes: Option<u64>,
    /// Where the encrypted chunks of large snapshots are kept while a daemon
    /// moves. A directory for this alone: what is in it is deleted.
    pub chunk_dir: Option<PathBuf>,
}

impl Default for MigrationLimits {
    fn default() -> Self {
        Self {
            max_snapshot_bytes: SMALL,
            max_inflight_bytes: None,
            chunk_dir: None,
        }
    }
}

impl MigrationLimits {
    /// The defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set [`Self::max_snapshot_bytes`].
    pub fn with_max_snapshot_bytes(mut self, bytes: u64) -> Self {
        self.max_snapshot_bytes = bytes;
        self
    }

    /// Set [`Self::max_inflight_bytes`].
    pub fn with_max_inflight_bytes(mut self, bytes: u64) -> Self {
        self.max_inflight_bytes = Some(bytes);
        self
    }

    /// Set [`Self::chunk_dir`].
    pub fn with_chunk_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.chunk_dir = Some(dir.into());
        self
    }

    /// Whether these can be used, and if not why.
    pub fn check(&self) -> Result<(), String> {
        let max = self.max_snapshot_bytes;
        if !(SMALL..=MAX_LARGE_SNAPSHOT_SIZE).contains(&max) {
            return Err(format!(
                "max_snapshot_bytes is {max}, and has to be from {SMALL} to \
                 {MAX_LARGE_SNAPSHOT_SIZE}"
            ));
        }
        if max > SMALL && !cfg!(feature = "dataforts") {
            return Err("snapshots over 64 MiB need the `dataforts` feature".into());
        }
        if max > SMALL && self.chunk_dir.is_none() {
            return Err("snapshots over 64 MiB need a chunk_dir".into());
        }
        if self
            .max_inflight_bytes
            .is_some_and(|inflight| inflight < max)
        {
            return Err("max_inflight_bytes is less than max_snapshot_bytes".into());
        }
        Ok(())
    }
}

/// What the migration has to know of the node it runs on.
pub trait MigrationNode: Send + Sync {
    /// The largest snapshot that `peer` has announced to accept.
    fn announced_snapshot_limit(&self, peer: u64) -> Option<u64>;
}

/// This node's part in moving large daemons, shared by the orchestrator and
/// the message handler.
#[derive(Default)]
pub struct LargeMoves {
    limits: RwLock<MigrationLimits>,
    node: RwLock<Option<Arc<dyn MigrationNode>>>,
}

impl LargeMoves {
    /// Use `limits`, if they pass [`MigrationLimits::check`]. Before the
    /// handler is given to a node, which announces them.
    pub fn set_limits(&self, limits: MigrationLimits) -> Result<(), String> {
        limits.check()?;
        *self.limits.write() = limits;
        Ok(())
    }

    /// The limits in use.
    pub fn limits(&self) -> MigrationLimits {
        self.limits.read().clone()
    }

    pub(crate) fn attach(&self, node: Arc<dyn MigrationNode>) {
        *self.node.write() = Some(node);
    }

    /// The tag to announce, if this node accepts more than others assume.
    pub(crate) fn tag(&self) -> Option<String> {
        let max = self.limits.read().max_snapshot_bytes;
        (max > SMALL).then(|| format!("{MAX_SNAPSHOT_TAG_PREFIX}{max}"))
    }

    /// The largest snapshot that this node can send to `target`.
    fn largest_to(&self, target: u64) -> u64 {
        if self.limits.read().chunk_dir.is_none() || !cfg!(feature = "dataforts") {
            return SMALL;
        }
        let node = self.node.read().clone();
        node.and_then(|node| node.announced_snapshot_limit(target))
            .map_or(SMALL, |max| max.clamp(SMALL, MAX_LARGE_SNAPSHOT_SIZE))
    }

    /// Refuse a snapshot of `size` bytes that `target` would not take.
    pub(crate) fn check_size(&self, size: u64, target: u64) -> Result<(), MigrationError> {
        if size <= SMALL {
            return Ok(());
        }
        let max = self.largest_to(target);
        if size <= max {
            return Ok(());
        }
        let bytes = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        Err(MigrationError::SnapshotTooLarge {
            size: bytes(size),
            max: bytes(max),
        })
    }
}

/// The limit in one of a peer's tags, if it is that one.
pub(crate) fn limit_in_tag(tag: &str) -> Option<u64> {
    tag.strip_prefix(MAX_SNAPSHOT_TAG_PREFIX)?.parse().ok()
}

impl std::fmt::Debug for LargeMoves {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LargeMoves")
            .field("limits", &*self.limits.read())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_have_to_be_usable() {
        let limits = MigrationLimits::new;
        assert_eq!(limits().check(), Ok(()));
        assert!(limits().with_max_snapshot_bytes(SMALL - 1).check().is_err());
        let large = limits().with_max_snapshot_bytes(SMALL + 1);
        assert!(large.check().is_err(), "without a directory");
        let large = large.with_chunk_dir("moves");
        assert_eq!(large.check().is_ok(), cfg!(feature = "dataforts"));
        let more = MAX_LARGE_SNAPSHOT_SIZE + 1;
        assert!(large.clone().with_max_snapshot_bytes(more).check().is_err());
        assert!(large.with_max_inflight_bytes(SMALL).check().is_err());
    }

    /// A node with the defaults says nothing, so that others assume of it
    /// what they do of every older version.
    #[test]
    fn only_a_larger_limit_is_announced() {
        let moves = LargeMoves::default();
        assert_eq!(moves.tag(), None);
        if cfg!(feature = "dataforts") {
            let limits = MigrationLimits::new()
                .with_max_snapshot_bytes(1 << 30)
                .with_chunk_dir("moves");
            moves.set_limits(limits).unwrap();
            assert_eq!(limit_in_tag(&moves.tag().unwrap()), Some(1 << 30));
        }
        assert_eq!(limit_in_tag("net.compute.migration_stream@1"), None);
        assert_eq!(limit_in_tag("net.compute.max_snapshot@many"), None);
    }

    #[cfg(feature = "dataforts")]
    #[test]
    fn what_can_be_sent_depends_on_both_nodes() {
        struct Peers;
        impl MigrationNode for Peers {
            fn announced_snapshot_limit(&self, peer: u64) -> Option<u64> {
                match peer {
                    1 => Some(200 << 20),
                    2 => Some(u64::MAX),
                    3 => Some(1),
                    _ => None,
                }
            }
        }
        let moves = LargeMoves::default();
        moves.attach(Arc::new(Peers));
        let max = |target| moves.largest_to(target);
        assert_eq!(max(1), SMALL, "this node has no directory");
        moves
            .set_limits(MigrationLimits::new().with_chunk_dir("moves"))
            .unwrap();
        assert_eq!(max(1), 200 << 20);
        assert_eq!(max(2), MAX_LARGE_SNAPSHOT_SIZE);
        assert_eq!((max(3), max(4)), (SMALL, SMALL), "never less than before");
        assert_eq!(moves.check_size(200 << 20, 1), Ok(()));
        assert_eq!(
            moves.check_size((200 << 20) + 1, 1),
            Err(MigrationError::SnapshotTooLarge {
                size: (200 << 20) + 1,
                max: 200 << 20,
            })
        );
    }
}
