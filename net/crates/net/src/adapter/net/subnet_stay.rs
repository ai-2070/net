//! Staying attached to a subnet.
//!
//! A verifier admits a node to a subnet for one session. After a reconnect the
//! node is out again, and a service that takes calls from that subnet refuses
//! it until it has presented its credentials once more. With
//! [`MeshNode::stay_in_subnet`] the node does that by itself: at every peer, on
//! every new session, and again when a peer says that it holds no attachment.
//!
//! Nothing here decides who is admitted. That is the verifier's
//! `admit_subnet_session`, as for a node that presents by hand.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{watch, Notify};

use super::super::subnet::admission_wire::{
    SubnetAdmissionError, SubnetAdmissionMsg, SUBPROTOCOL_SUBNET_ADMISSION,
};
use super::super::subnet::{SubnetAuthError, SubnetCredentialSet, SubnetRef, SubnetRights};
use super::MeshNode;

/// How long the first attempt at a peer takes at most. Doubles with each
/// failure up to [`ASK_LONGEST`], so that a slow link gets the time it needs.
const ASK_FIRST: Duration = Duration::from_millis(300);
const ASK_LONGEST: Duration = Duration::from_secs(5);

/// The pause after a failed attempt, which doubles as well.
const PAUSE_FIRST: Duration = Duration::from_millis(100);
const PAUSE_LONGEST: Duration = Duration::from_secs(60);

/// A peer's word that it holds no attachment is acted on this often at most.
const AGAIN_AT_MOST_EVERY: Duration = Duration::from_secs(1);

/// Attempts under way at once. A verifier answers 64 at a time, for all peers.
const AT_ONCE: usize = 32;

/// How long a protected call waits for an attachment that is being made.
pub(super) const CALL_WAITS: Duration = ASK_FIRST;

/// The nonce of a verdict that answers nothing: the verifier says by itself
/// that it holds no attachment. Requests draw theirs at random, and versions
/// that do not know this ignore it, as any verdict they did not ask for.
pub(super) const UNASKED: u64 = 0;

#[derive(Clone)]
struct Wanted {
    /// Tells the answer to this wish from that to an earlier one.
    generation: u64,
    set: Arc<SubnetCredentialSet>,
    subnet: SubnetRef,
}

/// Where this node stands at one peer.
struct AtPeer {
    session: u64,
    /// The last attempt's result on this session.
    answer: Option<Result<(), SubnetAdmissionError>>,
    asking: bool,
    asked: Option<Instant>,
    failures: u32,
    /// `None` if there is nothing left to ask on this session.
    next: Option<Instant>,
}

impl AtPeer {
    fn on(session: u64, now: Instant) -> Self {
        Self {
            session,
            answer: None,
            asking: false,
            asked: None,
            failures: 0,
            next: Some(now),
        }
    }

    fn answered(&mut self, answer: Result<(), SubnetAdmissionError>, now: Instant) {
        self.asking = false;
        self.next = match &answer {
            // A peer without the authority will not get it during a session.
            Ok(()) | Err(SubnetAdmissionError::Refused(SubnetAuthError::UnknownAuthority)) => None,
            Err(_) => {
                let pause = doubled(PAUSE_FIRST, self.failures, PAUSE_LONGEST);
                self.failures = self.failures.saturating_add(1);
                Some(now + pause)
            }
        };
        if answer.is_ok() {
            self.failures = 0;
        }
        self.answer = Some(answer);
    }
}

fn doubled(first: Duration, times: u32, longest: Duration) -> Duration {
    first.saturating_mul(1 << times.min(16)).min(longest)
}

#[derive(Default)]
struct State {
    generation: u64,
    wanted: Option<Wanted>,
    at: HashMap<u64, AtPeer>,
}

/// An attempt to start.
struct Ask {
    peer: u64,
    session: u64,
    budget: Duration,
    wanted: Wanted,
}

impl State {
    /// Bring the peers up to date with `sessions`, and take what is due.
    /// Returns when the next attempt is.
    fn round(&mut self, sessions: &HashMap<u64, u64>, now: Instant) -> (Vec<Ask>, Option<Instant>) {
        let Some(wanted) = &self.wanted else {
            return (Vec::new(), None);
        };
        self.at.retain(|peer, _| sessions.contains_key(peer));
        for (&peer, &session) in sessions {
            let at = (self.at.entry(peer)).or_insert_with(|| AtPeer::on(session, now));
            if at.session != session {
                *at = AtPeer::on(session, now);
            }
        }
        let mut room = AT_ONCE.saturating_sub(self.at.values().filter(|at| at.asking).count());
        let (mut asks, mut next) = (Vec::new(), None::<Instant>);
        for (&peer, at) in self.at.iter_mut().filter(|(_, at)| !at.asking) {
            match at.next {
                Some(when) if when <= now && room > 0 => {
                    room -= 1;
                    at.asking = true;
                    at.asked = Some(now);
                    asks.push(Ask {
                        peer,
                        session: at.session,
                        budget: doubled(ASK_FIRST, at.failures, ASK_LONGEST),
                        wanted: wanted.clone(),
                    });
                }
                // Without room, the end of an attempt starts the next round.
                Some(when) if when > now => next = Some(next.map_or(when, |n| n.min(when))),
                _ => {}
            }
        }
        (asks, next)
    }

    fn answered(&mut self, ask: &Ask, answer: Result<(), SubnetAdmissionError>, now: Instant) {
        if self.wanted.as_ref().map(|w| w.generation) != Some(ask.wanted.generation) {
            return;
        }
        if let Some(at) = self.at.get_mut(&ask.peer) {
            if at.session == ask.session {
                at.answered(answer, now);
            }
        }
    }

    fn ask_again(&mut self, peer: u64, now: Instant) {
        if let Some(at) = self.at.get_mut(&peer).filter(|at| !at.asking) {
            let earliest = at.asked.map_or(now, |asked| asked + AGAIN_AT_MOST_EVERY);
            at.answer = None;
            at.next = Some(at.next.unwrap_or(earliest).min(earliest).max(now));
        }
    }
}

pub(super) struct SubnetStay {
    /// Whether anything is wanted, for the call path.
    on: AtomicBool,
    state: parking_lot::Mutex<State>,
    wake: Notify,
    changed: watch::Sender<()>,
}

impl Default for SubnetStay {
    fn default() -> Self {
        Self {
            on: AtomicBool::new(false),
            state: parking_lot::Mutex::default(),
            wake: Notify::new(),
            changed: watch::Sender::new(()),
        }
    }
}

impl SubnetStay {
    pub(super) fn is_on(&self) -> bool {
        self.on.load(Ordering::Acquire)
    }

    fn want(&self, set: SubnetCredentialSet, subnet: SubnetRef) {
        let mut state = self.state.lock();
        state.generation += 1;
        state.wanted = Some(Wanted {
            generation: state.generation,
            set: Arc::new(set),
            subnet,
        });
        state.at.clear();
        self.on.store(true, Ordering::Release);
        drop(state);
        self.wake.notify_one();
    }

    /// Want nothing more. Returns the subnet, and the peers that hold an
    /// attachment there or may be about to.
    fn stop(&self) -> Option<(SubnetRef, Vec<u64>)> {
        let mut state = self.state.lock();
        self.on.store(false, Ordering::Release);
        let wanted = state.wanted.take()?;
        let at = std::mem::take(&mut state.at).into_iter();
        let held = at.filter(|(_, at)| at.asking || at.answer == Some(Ok(())));
        let peers = held.map(|(peer, _)| peer).collect();
        drop(state);
        let _ = self.changed.send(());
        Some((wanted.subnet, peers))
    }

    /// A peer that dialed this node was heard on the new session.
    pub(super) fn peer_is_ready(&self) {
        if self.is_on() {
            self.wake.notify_one();
        }
    }

    /// `peer` may have dropped the attachment while the session lives on.
    pub(super) fn ask_again(&self, peer: u64) {
        if self.is_on() {
            self.state.lock().ask_again(peer, Instant::now());
            self.wake.notify_one();
        }
    }

    fn answer(&self, peer: u64, session: u64) -> Option<Result<(), SubnetAdmissionError>> {
        let state = self.state.lock();
        let at = state.at.get(&peer).filter(|at| at.session == session)?;
        at.answer.clone()
    }
}

impl MeshNode {
    /// Stay attached to `subnet` at every peer this node has a session with,
    /// now and later, by presenting `set` there. It replaces what an earlier
    /// call asked for, and any attachment made with
    /// [`Self::present_subnet_credentials`].
    ///
    /// `set` reaches every native peer that knows the subnet's authority.
    /// Needs a node that was started.
    pub fn stay_in_subnet(&self, set: SubnetCredentialSet, subnet: SubnetRef) {
        self.subnet_stay.want(set, subnet);
    }

    /// Stop [`Self::stay_in_subnet`] and withdraw from the peers. Returns
    /// whether it was on.
    pub async fn leave_subnet(&self) -> bool {
        let Some((subnet, peers)) = self.subnet_stay.stop() else {
            return false;
        };
        let withdrawn = peers.into_iter().map(|peer| {
            // A peer that does not answer drops it with the session.
            self.withdraw_own_subnet_admission(peer, &subnet, ASK_FIRST)
        });
        futures::future::join_all(withdrawn).await;
        true
    }

    /// Wait until `peer` admits this node to the subnet of
    /// [`Self::stay_in_subnet`]. Ends early if the peer refuses.
    pub async fn wait_in_subnet(
        &self,
        peer: u64,
        within: Duration,
    ) -> Result<(), SubnetAdmissionError> {
        use SubnetAdmissionError::{Refused, Timeout};
        let ends = |answer: &Result<(), _>| matches!(answer, Ok(()) | Err(Refused(_)));
        self.subnet_answer(peer, within, ends)
            .await
            .unwrap_or(Err(Timeout))
    }

    /// Before a protected call: if this node is just attaching at `peer`,
    /// give that the time it needs. Whatever comes of it, the call goes ahead.
    pub(in crate::adapter::net) async fn settle_in_subnet(&self, peer: u64, within: Duration) {
        if self.subnet_stay.is_on() {
            let within = within.min(CALL_WAITS);
            let _ = self.subnet_answer(peer, within, |_| true).await;
        }
    }

    async fn subnet_answer(
        &self,
        peer: u64,
        within: Duration,
        ends: impl Fn(&Result<(), SubnetAdmissionError>) -> bool,
    ) -> Option<Result<(), SubnetAdmissionError>> {
        let mut changed = None;
        let until = tokio::time::Instant::now() + within;
        loop {
            if !self.subnet_stay.is_on() {
                let why = "this node does not stay in a subnet";
                return Some(Err(SubnetAdmissionError::Local(why.into())));
            }
            let Some(session) = self.peer_session_id(peer) else {
                return Some(Err(SubnetAdmissionError::NoSession));
            };
            let answer = self.subnet_stay.answer(peer, session);
            if let Some(answer) = answer.filter(|answer| ends(answer)) {
                return Some(answer);
            }
            // Listen first, then look again: an answer in between counts.
            let Some(changed) = &mut changed else {
                changed = Some(self.subnet_stay.changed.subscribe());
                continue;
            };
            let _ = (tokio::time::timeout_at(until, changed.changed()).await).ok()?;
        }
    }

    /// Say to `peer` that this node holds no attachment of it, if so. The
    /// failure verdict drops attachments, and the session can outlive it.
    pub(super) async fn tell_if_unattached(&self, peer: u64) {
        let Some(session) = self.peer_session_id(peer) else {
            return;
        };
        if self.subnet_authorities.is_empty()
            || (self.subnet_contexts.get_for_session(peer, session)).is_some()
        {
            return;
        }
        let verdict = SubnetAdmissionMsg::Verdict {
            nonce: UNASKED,
            refusal: Some(SubnetAuthError::WrongSession),
        };
        let _ = self
            .send_subprotocol_to_node(peer, SUBPROTOCOL_SUBNET_ADMISSION, &verdict.encode())
            .await;
    }

    pub(super) fn spawn_subnet_stay_loop(self: &Arc<Self>) {
        let (weak, stay) = (Arc::downgrade(self), self.subnet_stay.clone());
        let sessions = self.session_routing.clone();
        let (shutdown, notify) = (self.shutdown.clone(), self.shutdown_notify.clone());
        tokio::spawn(async move {
            let shutting_down = notify.notified();
            tokio::pin!(shutting_down);
            shutting_down.as_mut().enable();
            while !shutdown.load(Ordering::Acquire) {
                let next = match weak.upgrade() {
                    Some(node) if stay.is_on() => node.subnet_stay_round(),
                    Some(_) => None,
                    None => return,
                };
                let pause = async {
                    match next {
                        Some(next) => tokio::time::sleep_until(next.into()).await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    _ = stay.wake.notified() => {}
                    _ = sessions.attach_wake.notified() => {}
                    _ = pause => {}
                    _ = &mut shutting_down => return,
                }
            }
        });
    }

    fn subnet_stay_round(self: &Arc<Self>) -> Option<Instant> {
        // A browser is no verifier, and is not told of others.
        #[cfg(feature = "webrtc")]
        let is_native = |peer: &super::PeerInfo| {
            !peer.admission.is_provisional() && peer.admission.tenant().is_none()
        };
        #[cfg(not(feature = "webrtc"))]
        let is_native = |_: &super::PeerInfo| true;
        let native = self.peers.iter().filter(|peer| is_native(peer));
        let sessions = native.map(|peer| (peer.node_id, peer.session.session_id()));
        // What reaches a peer before it has installed the session is lost.
        // `peer_is_ready` says when.
        let ready =
            sessions.filter(|&(peer, session)| !self.first_inbound_push.owes(peer, session));
        let sessions = ready.collect();
        let (asks, next) = self
            .subnet_stay
            .state
            .lock()
            .round(&sessions, Instant::now());
        for ask in asks {
            let weak = Arc::downgrade(self);
            self.short_tasks.spawn(async move {
                let Some(node) = weak.upgrade() else {
                    return;
                };
                let (set, subnet) = (&ask.wanted.set, ask.wanted.subnet.clone());
                let answer = node
                    .present_subnet_credentials(
                        ask.peer,
                        set,
                        subnet,
                        SubnetRights::ATTACH,
                        ask.budget,
                    )
                    .await;
                if let Err(why) = &answer {
                    tracing::debug!(peer = format!("{:#x}", ask.peer), %why, "not attached");
                }
                let stay = &node.subnet_stay;
                stay.state.lock().answered(&ask, answer, Instant::now());
                let _ = stay.changed.send(());
                stay.wake.notify_one();
            });
        }
        next
    }
}
