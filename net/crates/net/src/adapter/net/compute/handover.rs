//! What a source keeps of a daemon it has handed over, until the target has it
//! for certain.
//!
//! At the cutover the source stops its daemon, and the target goes live a
//! moment later. If the target crashed in between, the daemon was on neither
//! node. The source now keeps the stopped daemon as it is, a frozen copy, with
//! every event up to the cutover in it. It lets go of it when the target says
//! that the daemon is live there.
//!
//! The copy goes on only if the target says that it does not have the daemon,
//! and will not take it any more: it has restarted, or has dropped a copy that
//! was not live yet. That a target is silent proves nothing. Then the copy
//! stays frozen, and only the caller can decide
//! ([`super::MigrationSourceHandler::frozen_daemons`]).
//!
//! A target that has gone live and restarts has forgotten that it was, and
//! says that it does not have the daemon. That is true, unless it had passed it
//! on to a third node. So a target does not pass a daemon on before the last
//! source has let go of its copy, or ten minutes are over, after which
//! that source no longer acts on such an answer by itself.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::migration::MigrationError;
use super::migration_target::SnapshotId;
use super::orchestrator::DEFAULT_PROGRESS_TIMEOUT;
use super::registry::Slot;
use super::snapshot_proof::now_us;
use crate::adapter::net::identity::{EntityId, EntityKeypair};

/// Keeps this signature from being taken for any other the key has made.
const DOMAIN: &[u8] = b"net-migration-handover-v1";

/// For how long after the handover a source takes a daemon back by itself when
/// the target says that it does not have it, and a target does not pass the
/// daemon on while the source has not let go of its copy.
pub(crate) const TAKE_BACK_WINDOW: Duration = Duration::from_secs(600);

/// How long a frozen copy is kept. It is then dropped.
pub const FROZEN_TTL: Duration = Duration::from_secs(60 * 60);

/// The most daemons that one node keeps frozen. Beyond that it hands none over.
pub const MAX_FROZEN: usize = 1_000;

/// How long a target may hold a copy that gets no further before the source
/// asks for it back.
const RECALL_AFTER: Duration = if cfg!(test) {
    Duration::from_millis(100)
} else {
    DEFAULT_PROGRESS_TIMEOUT
};

/// How often one node asks or tells the other, at first and at the most.
const FIRST_INTERVAL: Duration = if cfg!(test) {
    Duration::from_millis(20)
} else {
    Duration::from_secs(2)
};
const LAST_INTERVAL: Duration = Duration::from_secs(30);

/// For how long an answer says that the target is there. More than the longest
/// time between two questions.
const ANSWERS_FOR: Duration = if cfg!(test) {
    Duration::from_millis(100)
} else {
    Duration::from_secs(45)
};

/// Since when something is.
#[derive(Debug, Clone, Copy)]
struct Since {
    at: Instant,
    wall_us: u64,
    /// Test-only: how much older it is to be.
    #[cfg(test)]
    more: Duration,
}

impl Since {
    fn now() -> Self {
        Self {
            at: Instant::now(),
            wall_us: now_us(),
            #[cfg(test)]
            more: Duration::ZERO,
        }
    }

    /// How long this node has run since then.
    fn elapsed(&self) -> Duration {
        #[cfg(test)]
        return self.at.elapsed() + self.more;
        #[cfg(not(test))]
        self.at.elapsed()
    }

    /// How much time may have passed. On some systems the monotonic clock
    /// stands still while the machine sleeps, and the other node does not sleep
    /// with it.
    fn at_most(&self) -> Duration {
        let wall = Duration::from_micros(now_us().saturating_sub(self.wall_us));
        self.elapsed().max(wall)
    }
}

/// How long to wait before the next message about something of this age.
fn interval(age: Duration) -> Duration {
    (age / 10).clamp(FIRST_INTERVAL, LAST_INTERVAL)
}

/// Named by a source that keeps a frozen copy: in `CleanupComplete`, and passed
/// on to the target in `ActivateTarget`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldCopy {
    /// A random number that stands for this handover.
    pub handover: u64,
    /// Whether the source may take the daemon back by itself. The target then
    /// does not pass it on before the source has let go of its copy.
    pub settle: bool,
}

/// What the source and the target of a move tell each other about the frozen
/// copy, in [`super::MigrationMessage::HandoverStatus`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandoverStatus {
    /// Source to target: I keep a frozen copy. What has become of the daemon?
    Held(Option<Box<HandoverClaim>>),
    /// Source to target: drop your copy if it is not live.
    Recall(Option<Box<HandoverClaim>>),
    /// Source to target: my caller has said that you are gone, and the daemon
    /// goes on here. Stop yours.
    TakenBack,
    /// Source to target: I have no copy of it any more.
    Settled,
    /// Target to source, also by way of the orchestrator: it is live here, or
    /// has been.
    Live,
    /// Target to source: I have restored it, and it is not live yet.
    Waiting {
        /// A number that changes when the copy gets further.
        progress: u64,
    },
    /// Target to source: I do not have it, and will not take the snapshot of
    /// the claim any more.
    NotHere,
    /// Target to source: I had a copy, and have dropped or stopped it.
    GivenBack,
}

/// Shows that a question about a handover is from the node that the daemon ran
/// on, and names the snapshot that the target must not take any more. Without
/// it anybody could have a target remember any number of snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoverClaim {
    /// The daemon. Its origin hash is the one in the message.
    pub entity_id: EntityId,
    /// The snapshot's [`SnapshotId::digest`].
    pub digest: [u8; 32],
    /// The snapshot's [`SnapshotId::signed_at_us`].
    pub signed_at_us: u64,
    /// By the daemon's key.
    pub signature: [u8; 64],
}

impl HandoverClaim {
    /// Its size on the wire.
    pub const SIZE: usize = 32 + 32 + 8 + 64;

    fn transcript(&self, handover: u64, source_node: u64, target_node: u64) -> Vec<u8> {
        let mut out = DOMAIN.to_vec();
        out.extend_from_slice(self.entity_id.as_bytes());
        out.extend_from_slice(&self.digest);
        for number in [self.signed_at_us, handover, source_node, target_node] {
            out.extend_from_slice(&number.to_le_bytes());
        }
        out
    }

    /// `None` for a daemon that runs without its private key, or whose snapshot
    /// has no date.
    fn sign(
        keypair: &EntityKeypair,
        snapshot: &SnapshotId,
        handover: u64,
        source_node: u64,
        target_node: u64,
    ) -> Option<Self> {
        let mut claim = Self {
            entity_id: keypair.entity_id().clone(),
            digest: snapshot.digest,
            signed_at_us: snapshot.signed_at_us?,
            signature: [0; 64],
        };
        let transcript = claim.transcript(handover, source_node, target_node);
        claim.signature = keypair.try_sign(&transcript).ok()?.to_bytes();
        Some(claim)
    }

    /// The snapshot, if the daemon has signed this for these nodes.
    pub(crate) fn check(
        &self,
        daemon_origin: u64,
        handover: u64,
        source_node: u64,
        target_node: u64,
    ) -> Option<SnapshotId> {
        let transcript = self.transcript(handover, source_node, target_node);
        let signed = self.entity_id.origin_hash() == daemon_origin
            && self
                .entity_id
                .verify_bytes(&transcript, &self.signature)
                .is_ok();
        signed.then_some(SnapshotId {
            digest: self.digest,
            signed_at_us: Some(self.signed_at_us),
        })
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::SIZE);
        out.extend_from_slice(self.entity_id.as_bytes());
        out.extend_from_slice(&self.digest);
        out.extend_from_slice(&self.signed_at_us.to_le_bytes());
        out.extend_from_slice(&self.signature);
        out
    }

    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (entity_id, rest) = bytes.split_first_chunk()?;
        let (digest, rest) = rest.split_first_chunk()?;
        let (signed_at_us, rest) = rest.split_first_chunk()?;
        Some(Self {
            entity_id: EntityId::from_bytes(*entity_id),
            digest: *digest,
            signed_at_us: u64::from_le_bytes(*signed_at_us),
            signature: *rest.first_chunk()?,
        })
    }
}

impl HandoverStatus {
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let claimed = |kind: u8, claim: &Option<Box<HandoverClaim>>| {
            let mut out = vec![kind];
            out.extend(claim.iter().flat_map(|claim| claim.to_bytes()));
            out
        };
        match self {
            Self::Held(claim) => claimed(0, claim),
            Self::Recall(claim) => claimed(1, claim),
            Self::TakenBack => vec![2],
            Self::Settled => vec![3],
            Self::Live => vec![4],
            Self::Waiting { progress } => {
                let mut out = vec![5];
                out.extend_from_slice(&progress.to_le_bytes());
                out
            }
            Self::NotHere => vec![6],
            Self::GivenBack => vec![7],
        }
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (kind, rest) = bytes.split_first()?;
        let claim = || HandoverClaim::from_bytes(rest).map(Box::new);
        Some(match kind {
            0 => Self::Held(claim()),
            1 => Self::Recall(claim()),
            2 => Self::TakenBack,
            3 => Self::Settled,
            4 => Self::Live,
            5 => Self::Waiting {
                progress: u64::from_le_bytes(*rest.first_chunk()?),
            },
            6 => Self::NotHere,
            7 => Self::GivenBack,
            _ => return None,
        })
    }
}

/// Why a daemon is frozen on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FrozenReason {
    /// The target has not said yet what has become of it, or has stopped
    /// answering.
    TargetSilent,
    /// The target answers, and its copy is not live yet.
    TargetWaiting,
    /// The target says that it does not have the daemon. This node does not
    /// take it back by itself, because too much time has passed or the daemon
    /// cannot sign.
    TargetLostIt,
    /// It was live here, and the node it came from has taken it back.
    TakenBack,
}

impl FrozenReason {
    /// A name for it, the same in every language.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::TargetSilent => "target-silent",
            Self::TargetWaiting => "target-waiting",
            Self::TargetLostIt => "target-lost-it",
            Self::TakenBack => "taken-back",
        }
    }
}

/// A stopped daemon that a node keeps. See
/// [`super::MigrationSourceHandler::frozen_daemons`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FrozenDaemon {
    /// The daemon.
    pub origin_hash: u64,
    /// The node that has the daemon now, if it still exists.
    pub other_node: u64,
    /// Why it is frozen.
    pub reason: FrozenReason,
    /// Since how long. After [`FROZEN_TTL`] it is dropped.
    pub age: Duration,
}

struct Frozen {
    slot: Slot,
    handover: u64,
    other_node: u64,
    orchestrator_node: u64,
    /// Whether this node may take it back by itself.
    settle: bool,
    /// Whether the daemon can sign a [`HandoverClaim`].
    signs: bool,
    /// That, once it was needed.
    claim: Option<Box<HandoverClaim>>,
    source_node: u64,
    snapshot: Option<SnapshotId>,
    since: Since,
    asked_at: Instant,
    /// What the other node has said last.
    said: Option<(FrozenReason, Instant)>,
    progress: u64,
    progress_at: Instant,
    /// The caller wants it back.
    recall: bool,
}

impl Frozen {
    /// Signed when it is asked for, as the daemon stands still while it is being
    /// frozen.
    fn claim(&mut self) -> Option<Box<HandoverClaim>> {
        if let (true, None, Some(snapshot)) = (self.signs, &self.claim, &self.snapshot) {
            let keypair = self.slot.host.lock().keypair().clone();
            let (source, target) = (self.source_node, self.other_node);
            let claim = HandoverClaim::sign(&keypair, snapshot, self.handover, source, target);
            self.claim = claim.map(Box::new);
        }
        self.claim.clone()
    }

    fn reason(&self) -> FrozenReason {
        match self.said {
            Some((FrozenReason::TargetWaiting, at)) if at.elapsed() > ANSWERS_FOR => {
                FrozenReason::TargetSilent
            }
            Some((reason, _)) => reason,
            None => FrozenReason::TargetSilent,
        }
    }
}

/// A daemon that a source is about to freeze.
pub(crate) struct Freeze {
    pub slot: Slot,
    pub target_node: u64,
    pub orchestrator_node: u64,
    pub source_node: u64,
    pub snapshot: Option<SnapshotId>,
    /// Whether the source can ask the target.
    pub reaches_target: bool,
}

/// A frozen daemon that is to go on.
pub(crate) struct Thawed {
    pub slot: Slot,
    /// Who may still wait for the end of the move.
    pub orchestrator_node: Option<u64>,
}

/// What is to become of a frozen daemon when the caller wants it back.
pub(crate) enum BringBack {
    /// It goes on.
    Now(Box<Thawed>),
    /// The target has to give its copy back first.
    Asked,
}

/// A daemon that came to this node and went live, whose last source keeps a
/// copy that it has not let go of yet.
struct Arrival {
    source_node: u64,
    held: HeldCopy,
    since: Since,
    told_at: Instant,
    /// The orchestrator has not been told that the daemon is live here. It is once
    /// the source has let go, so that the daemon can move on at once.
    owes_ack: bool,
}

/// What a node remembers of handovers, as the source and as the target.
#[derive(Default)]
pub(crate) struct Handovers {
    frozen: Mutex<HashMap<u64, Frozen>>,
    arrivals: Mutex<HashMap<u64, Arrival>>,
    /// The daemons that a caller has brought back without the target's word:
    /// by daemon and handover, the target. There is one for each such call.
    taken_back: Mutex<HashMap<(u64, u64), u64>>,
    /// Test-only: what to use for [`RECALL_AFTER`].
    #[cfg(test)]
    recall_after: Mutex<Option<Duration>>,
}

/// A message about a daemon for a node.
pub(crate) type Status = (u64, u64, u64, HandoverStatus);

impl Handovers {
    /// Whether another daemon can be frozen.
    pub(crate) fn has_room(&self) -> bool {
        self.frozen.lock().len() < MAX_FROZEN
    }

    pub(crate) fn is_frozen(&self, daemon_origin: u64) -> bool {
        self.frozen.lock().contains_key(&daemon_origin)
    }

    /// Keep a daemon that has been handed over.
    pub(crate) fn freeze(&self, daemon_origin: u64, handover: u64, freeze: Freeze) -> HeldCopy {
        let dated = freeze.snapshot.is_some_and(|it| it.signed_at_us.is_some());
        let signs = dated && !freeze.slot.host.lock().keypair().is_read_only();
        let settle = freeze.reaches_target && signs;
        let now = Instant::now();
        let frozen = Frozen {
            slot: freeze.slot,
            handover,
            other_node: freeze.target_node,
            orchestrator_node: freeze.orchestrator_node,
            settle,
            signs,
            claim: None,
            source_node: freeze.source_node,
            snapshot: freeze.snapshot,
            since: Since::now(),
            asked_at: now,
            said: None,
            progress: 0,
            progress_at: now,
            recall: false,
        };
        let last = self.frozen.lock().insert(daemon_origin, frozen);
        drop(last);
        HeldCopy { handover, settle }
    }

    /// Forget the frozen copy of `daemon_origin`: the daemon is live, or moves
    /// again. With `handover`, only the copy of that one. Returns whether there
    /// was one.
    pub(crate) fn release(&self, daemon_origin: u64, handover: Option<u64>) -> bool {
        let mut frozen = self.frozen.lock();
        let is_it = frozen
            .get(&daemon_origin)
            .is_some_and(|it| handover.is_none_or(|h| h == it.handover));
        let gone = is_it.then(|| frozen.remove(&daemon_origin)).flatten();
        // The daemon's own code runs when it is dropped.
        drop(frozen);
        gone.is_some()
    }

    /// Drop all frozen copies. Returns the daemons.
    pub(crate) fn release_all(&self) -> Vec<u64> {
        let all = std::mem::take(&mut *self.frozen.lock());
        all.into_keys().collect()
    }

    /// Note that the target comes further with what it fetches from here.
    #[cfg(feature = "dataforts")]
    pub(crate) fn touch(&self, daemon_origin: u64) {
        if let Some(frozen) = self.frozen.lock().get_mut(&daemon_origin) {
            frozen.progress_at = Instant::now();
        }
    }

    /// The target has answered about `handover`. Returns the daemon if it is to
    /// go on here.
    pub(crate) fn answered(
        &self,
        daemon_origin: u64,
        handover: u64,
        from_node: u64,
        status: &HandoverStatus,
    ) -> Option<Thawed> {
        let mut all = self.frozen.lock();
        let frozen = all.get_mut(&daemon_origin)?;
        if (frozen.handover, frozen.other_node) != (handover, from_node) {
            return None;
        }
        let back = match status {
            HandoverStatus::Waiting { progress } => {
                frozen.said = Some((FrozenReason::TargetWaiting, Instant::now()));
                if frozen.progress != *progress {
                    frozen.progress = *progress;
                    frozen.progress_at = Instant::now();
                }
                false
            }
            HandoverStatus::GivenBack => true,
            HandoverStatus::NotHere => {
                let in_time = frozen.since.at_most() < TAKE_BACK_WINDOW;
                if !(frozen.settle && in_time) {
                    let known = matches!(frozen.said, Some((FrozenReason::TargetLostIt, _)));
                    if !known {
                        tracing::warn!(
                            origin = format!("{daemon_origin:#x}"),
                            target_node = format!("{from_node:#x}"),
                            "the target of a move says that it does not have the daemon. It \
                             stays frozen here, as it may have moved on since: bring it back \
                             if it has not",
                        );
                    }
                    frozen.said = Some((FrozenReason::TargetLostIt, Instant::now()));
                }
                frozen.settle && in_time
            }
            _ => false,
        };
        if !back {
            return None;
        }
        let frozen = all.remove(&daemon_origin)?;
        Some(Thawed {
            slot: frozen.slot,
            orchestrator_node: Some(frozen.orchestrator_node),
        })
    }

    /// The caller wants a frozen daemon back.
    pub(crate) fn bring_back(&self, daemon_origin: u64) -> Result<BringBack, MigrationError> {
        let mut all = self.frozen.lock();
        let frozen = all
            .get_mut(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;
        let reason = frozen.reason();
        if reason == FrozenReason::TargetWaiting {
            // It could go live at any moment.
            if !frozen.signs {
                return Err(MigrationError::StateFailed(format!(
                    "target {:#x} answers and holds a copy that may still go live, and the \
                     daemon cannot sign that it wants it back. Stop the target first",
                    frozen.other_node
                )));
            }
            frozen.recall = true;
            return Ok(BringBack::Asked);
        }
        let frozen = all
            .remove(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;
        drop(all);
        if reason == FrozenReason::TargetSilent {
            let key = (daemon_origin, frozen.handover);
            self.taken_back.lock().insert(key, frozen.other_node);
        }
        Ok(BringBack::Now(Box::new(Thawed {
            slot: frozen.slot,
            orchestrator_node: (reason != FrozenReason::TakenBack)
                .then_some(frozen.orchestrator_node),
        })))
    }

    /// The question to ask about one frozen daemon now.
    pub(crate) fn question(&self, daemon_origin: u64) -> Option<Status> {
        let mut all = self.frozen.lock();
        let frozen = all.get_mut(&daemon_origin)?;
        Some(self.ask(daemon_origin, frozen))
    }

    /// How long a target may stand still before the source asks for the
    /// daemon back.
    fn recall_after(&self) -> Duration {
        #[cfg(test)]
        if let Some(after) = *self.recall_after.lock() {
            return after;
        }
        RECALL_AFTER
    }

    /// Wait as long as a node in production does before asking for a daemon
    /// back. Over a network that loses messages, the short time of the other
    /// tests is over while a message is still being resent.
    #[cfg(test)]
    pub(crate) fn be_patient(&self) {
        *self.recall_after.lock() = Some(DEFAULT_PROGRESS_TIMEOUT);
    }

    fn ask(&self, daemon_origin: u64, frozen: &mut Frozen) -> Status {
        frozen.asked_at = Instant::now();
        let stands_still = frozen.reason() == FrozenReason::TargetWaiting
            && frozen.progress_at.elapsed() >= self.recall_after();
        let claim = frozen.claim();
        let status = if frozen.recall || stands_still {
            HandoverStatus::Recall(claim)
        } else {
            HandoverStatus::Held(claim)
        };
        (frozen.other_node, daemon_origin, frozen.handover, status)
    }

    /// Whether a caller has brought back the daemon of this handover.
    pub(crate) fn was_taken_back(&self, daemon_origin: u64, handover: u64) -> bool {
        let taken_back = self.taken_back.lock();
        taken_back.contains_key(&(daemon_origin, handover))
    }

    /// The target has stopped its copy of a daemon that was taken back.
    pub(crate) fn target_stopped(&self, daemon_origin: u64, handover: u64, from_node: u64) {
        let mut taken_back = self.taken_back.lock();
        let key = (daemon_origin, handover);
        if taken_back.get(&key) == Some(&from_node) {
            taken_back.remove(&key);
        }
    }

    /// Target side: a daemon has gone live here, and its source keeps a copy.
    /// `owes_ack` if the orchestrator is to be told once that is over.
    pub(crate) fn arrived(
        &self,
        daemon_origin: u64,
        source_node: u64,
        held: HeldCopy,
        owes_ack: bool,
    ) {
        let arrival = Arrival {
            source_node,
            held,
            since: Since::now(),
            told_at: Instant::now(),
            owes_ack,
        };
        self.arrivals.lock().insert(daemon_origin, arrival);
    }

    /// Whether `daemon_origin` has come here with this handover.
    pub(crate) fn has_arrived(&self, daemon_origin: u64, handover: u64, source_node: u64) -> bool {
        let arrivals = self.arrivals.lock();
        arrivals
            .get(&daemon_origin)
            .is_some_and(|it| (it.held.handover, it.source_node) == (handover, source_node))
    }

    /// The orchestrator is told that the daemon is live.
    pub(crate) fn acknowledged(&self, daemon_origin: u64) {
        if let Some(arrival) = self.arrivals.lock().get_mut(&daemon_origin) {
            arrival.owes_ack = false;
        }
    }

    /// The source has let go of its copy, or has taken it back. Returns `None` if
    /// that is known, and else whether the orchestrator is still to be told that
    /// the daemon is live.
    pub(crate) fn settled(
        &self,
        daemon_origin: u64,
        handover: u64,
        source_node: u64,
    ) -> Option<bool> {
        if !self.has_arrived(daemon_origin, handover, source_node) {
            return None;
        }
        let arrival = self.arrivals.lock().remove(&daemon_origin);
        arrival.map(|it| it.owes_ack)
    }

    /// Fails while the last source of `daemon_origin` might take it back by
    /// itself.
    pub(crate) fn may_move_on(&self, daemon_origin: u64) -> Result<(), MigrationError> {
        let arrivals = self.arrivals.lock();
        match arrivals.get(&daemon_origin) {
            Some(it) if it.held.settle && it.since.elapsed() < TAKE_BACK_WINDOW => {
                Err(MigrationError::StateFailed(format!(
                    "the daemon has just come here from {:#x}, which has not confirmed yet that \
                     it has let go of its copy. It can move on once it has, or in ten minutes",
                    it.source_node
                )))
            }
            _ => Ok(()),
        }
    }

    /// What to ask and tell other nodes now, and what is over. `runs_here` says
    /// whether a daemon is registered on this node.
    pub(crate) fn sweep(&self, runs_here: impl Fn(u64) -> bool) -> Vec<Status> {
        let mut out = Vec::new();
        let mut over = Vec::new();
        {
            let mut all = self.frozen.lock();
            let gone: Vec<u64> = all
                .iter()
                .filter(|(origin, it)| it.since.elapsed() >= FROZEN_TTL || runs_here(**origin))
                .map(|(origin, _)| *origin)
                .collect();
            for origin in gone {
                over.extend(all.remove(&origin).map(|it| (origin, it)));
            }
            for (origin, frozen) in all.iter_mut() {
                let asks = !matches!(frozen.said, Some((FrozenReason::TakenBack, _)));
                let every = interval(frozen.since.elapsed());
                if asks && (frozen.recall || frozen.asked_at.elapsed() >= every) {
                    out.push(self.ask(*origin, frozen));
                }
            }
        }
        for (origin, frozen) in over {
            tracing::warn!(
                origin = format!("{origin:#x}"),
                other_node = format!("{:#x}", frozen.other_node),
                reason = frozen.reason().as_str(),
                "frozen copy of a daemon dropped: it is too old, or the daemon runs here again",
            );
        }
        let mut arrivals = self.arrivals.lock();
        arrivals.retain(|origin, it| runs_here(*origin) || it.since.elapsed() < FROZEN_TTL);
        for (origin, it) in arrivals.iter_mut() {
            if it.told_at.elapsed() >= interval(it.since.elapsed()) {
                it.told_at = Instant::now();
                out.push((
                    it.source_node,
                    *origin,
                    it.held.handover,
                    HandoverStatus::Live,
                ));
            }
        }
        out
    }

    /// Target side: keep the daemon that its last source has taken back.
    pub(crate) fn freeze_taken_back(&self, daemon_origin: u64, slot: Slot, source_node: u64) {
        let now = Instant::now();
        let frozen = Frozen {
            slot,
            handover: 0,
            other_node: source_node,
            orchestrator_node: source_node,
            settle: false,
            signs: false,
            claim: None,
            source_node,
            snapshot: None,
            since: Since::now(),
            asked_at: now,
            said: Some((FrozenReason::TakenBack, now)),
            progress: 0,
            progress_at: now,
            recall: false,
        };
        let last = self.frozen.lock().insert(daemon_origin, frozen);
        drop(last);
    }

    /// The daemons that are frozen here.
    pub(crate) fn list(&self) -> Vec<FrozenDaemon> {
        let frozen = self.frozen.lock();
        let mut list: Vec<_> = frozen
            .iter()
            .map(|(origin, it)| FrozenDaemon {
                origin_hash: *origin,
                other_node: it.other_node,
                reason: it.reason(),
                age: it.since.elapsed(),
            })
            .collect();
        list.sort_by_key(|it| it.origin_hash);
        list
    }

    /// Test-only: let `by` pass for all that is remembered here.
    #[cfg(test)]
    pub(crate) fn grow_older(&self, by: Duration) {
        for frozen in self.frozen.lock().values_mut() {
            frozen.since.more += by;
        }
        for arrival in self.arrivals.lock().values_mut() {
            arrival.since.more += by;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_status_is_read_as_it_was_written() {
        let keypair = EntityKeypair::generate();
        let snapshot = SnapshotId {
            digest: [7; 32],
            signed_at_us: Some(99),
        };
        let claim = HandoverClaim::sign(&keypair, &snapshot, 5, 1, 2).unwrap();
        for status in [
            HandoverStatus::Held(None),
            HandoverStatus::Held(Some(Box::new(claim.clone()))),
            HandoverStatus::Recall(Some(Box::new(claim))),
            HandoverStatus::TakenBack,
            HandoverStatus::Settled,
            HandoverStatus::Live,
            HandoverStatus::Waiting { progress: 77 },
            HandoverStatus::NotHere,
            HandoverStatus::GivenBack,
        ] {
            let bytes = status.to_bytes();
            assert_eq!(HandoverStatus::from_bytes(&bytes), Some(status));
        }
        assert_eq!(HandoverStatus::from_bytes(&[]), None);
        assert_eq!(HandoverStatus::from_bytes(&[8]), None);
        assert_eq!(HandoverStatus::from_bytes(&[5, 1]), None, "cut short");
    }

    /// A claim is good for one handover between two nodes.
    #[test]
    fn a_claim_is_checked() {
        let keypair = EntityKeypair::generate();
        let origin = keypair.origin_hash();
        let snapshot = SnapshotId {
            digest: [7; 32],
            signed_at_us: Some(99),
        };
        let claim = HandoverClaim::sign(&keypair, &snapshot, 5, 1, 2).unwrap();
        assert_eq!(claim.check(origin, 5, 1, 2), Some(snapshot));
        assert_eq!(claim.check(origin + 1, 5, 1, 2), None);
        assert_eq!(claim.check(origin, 6, 1, 2), None);
        assert_eq!(claim.check(origin, 5, 3, 2), None);
        assert_eq!(claim.check(origin, 5, 1, 3), None);
        let mut changed = claim;
        changed.digest = [8; 32];
        assert_eq!(changed.check(origin, 5, 1, 2), None);
        let undated = SnapshotId {
            signed_at_us: None,
            ..snapshot
        };
        assert_eq!(HandoverClaim::sign(&keypair, &undated, 5, 1, 2), None);
    }
}
