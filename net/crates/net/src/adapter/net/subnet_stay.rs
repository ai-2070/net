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

/// When a peer whose attachment was dropped is told, and told again as long as
/// it has none: nothing says whether it heard.
const TELL_AFTER: [Duration; 3] = [
    Duration::ZERO,
    Duration::from_millis(500),
    Duration::from_secs(2),
];

/// Attempts under way at once. A verifier answers 64 at a time, for all peers.
const AT_ONCE: usize = 32;

/// How long leaving takes at most: an attempt under way gets [`ASK_FIRST`] to
/// end, and so does the withdrawal after it.
const LEAVE_WITHIN: Duration = Duration::from_millis(900);

/// How long a protected call waits for an attachment that is being made.
pub(super) const CALL_WAITS: Duration = ASK_FIRST;

/// The nonce of a verdict that answers nothing: the verifier says by itself
/// that it holds no attachment. Requests draw theirs at random, and versions
/// that do not know this ignore it, as any verdict they did not ask for.
pub(super) const UNASKED: u64 = 0;

#[derive(Clone)]
struct Wanted {
    set: Arc<SubnetCredentialSet>,
    subnet: SubnetRef,
}

/// Where this node stands at one peer.
struct AtPeer {
    session: u64,
    /// The last attempt's result on this session.
    answer: Option<Result<(), SubnetAdmissionError>>,
    /// Something is under way with this peer. Never two things at once: the
    /// peer keeps one attachment, and what reaches it last would count.
    busy: bool,
    asked: Option<Instant>,
    failures: u32,
    /// `None` if there is nothing left to ask on this session.
    next: Option<Instant>,
    /// Where the peer may hold this node: the subnet it admitted it to, and
    /// those from which no answer came.
    held: Vec<SubnetRef>,
    /// The peer said during a visit that it holds nothing. It may have said so
    /// after the answer that the visit ends with.
    told_out: bool,
    /// `answer` was that this node is in, and the peer may have dropped it
    /// since. It counts for calls until the next visit starts.
    doubted: bool,
}

impl AtPeer {
    fn on(session: u64, now: Instant) -> Self {
        Self {
            session,
            answer: None,
            busy: false,
            asked: None,
            failures: 0,
            next: Some(now),
            held: Vec::new(),
            told_out: false,
            doubted: false,
        }
    }

    /// Something else is wanted from now on.
    fn start_over(&mut self, now: Instant) {
        self.answer = None;
        self.failures = 0;
        self.next = Some(now);
        self.told_out = false;
        self.doubted = false;
    }

    /// Visit the peer again, soon.
    fn look_again(&mut self, now: Instant) {
        let earliest = self.asked.map_or(now, |asked| asked + AGAIN_AT_MOST_EVERY);
        self.next = Some(self.next.unwrap_or(earliest).min(earliest).max(now));
    }

    /// What an attempt to get into `subnet` says about where this node is.
    fn learn(&mut self, subnet: &SubnetRef, answer: &Result<(), SubnetAdmissionError>) {
        use SubnetAdmissionError::Refused;
        match answer {
            // A peer keeps one attachment.
            Ok(()) => self.held = vec![subnet.clone()],
            // It may be that the verdict was lost and this answers a copy.
            Err(Refused(SubnetAuthError::WrongChallenge)) => self.may_hold(subnet),
            // Whatever it held before, it still does.
            Err(Refused(_)) => {}
            Err(_) => self.may_hold(subnet),
        }
    }

    fn may_hold(&mut self, subnet: &SubnetRef) {
        if !self.held.contains(subnet) {
            self.held.push(subnet.clone());
        }
    }

    fn answered(&mut self, answer: Result<(), SubnetAdmissionError>, now: Instant) {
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

/// Whether `answer` is about the credentials. The others are about a challenge
/// that was spent or a session that was replaced.
fn is_final(answer: &Result<(), SubnetAdmissionError>) -> bool {
    use SubnetAuthError::{WrongChallenge, WrongSession};
    match answer {
        Ok(()) => true,
        Err(SubnetAdmissionError::Refused(why)) => !matches!(why, WrongChallenge | WrongSession),
        Err(_) => false,
    }
}

fn doubled(first: Duration, times: u32, longest: Duration) -> Duration {
    first.saturating_mul(1 << times.min(16)).min(longest)
}

#[derive(Default)]
struct State {
    /// Counts what was wanted, to tell the answers apart.
    generation: u64,
    wanted: Option<Wanted>,
    at: HashMap<u64, AtPeer>,
}

/// Something to do at one peer: leave these subnets, then get into that one.
struct Visit {
    peer: u64,
    session: u64,
    generation: u64,
    leave: Vec<SubnetRef>,
    enter: Option<(Wanted, Duration)>,
}

/// What came of a [`Visit`].
struct Visited {
    left: Vec<SubnetRef>,
    /// `None` if it did not try to get in.
    answer: Option<Result<(), SubnetAdmissionError>>,
}

impl State {
    /// Bring the peers up to date with `sessions`, and take what is due.
    /// Returns when the next visit is.
    fn round(
        &mut self,
        sessions: &HashMap<u64, u64>,
        now: Instant,
    ) -> (Vec<Visit>, Option<Instant>) {
        // An attachment ends with its session.
        (self.at).retain(|peer, at| sessions.get(peer) == Some(&at.session));
        if self.wanted.is_some() {
            for (&peer, &session) in sessions {
                (self.at.entry(peer)).or_insert_with(|| AtPeer::on(session, now));
            }
        } else {
            self.at.retain(|_, at| at.busy || !at.held.is_empty());
        }
        let mut room = match &self.wanted {
            Some(_) => AT_ONCE.saturating_sub(self.at.values().filter(|at| at.busy).count()),
            None => usize::MAX,
        };
        let (mut visits, mut next) = (Vec::new(), None::<Instant>);
        for (&peer, at) in self.at.iter_mut().filter(|(_, at)| !at.busy) {
            match at.next {
                Some(when) if when <= now && room > 0 => {
                    room -= 1;
                    at.busy = true;
                    at.asked = Some(now);
                    if std::mem::take(&mut at.doubted) {
                        at.answer = None;
                    }
                    let wanted = self.wanted.clone();
                    let stays = wanted.as_ref().map(|wanted| &wanted.subnet);
                    let leave = at.held.iter().filter(|held| Some(*held) != stays);
                    visits.push(Visit {
                        peer,
                        session: at.session,
                        generation: self.generation,
                        leave: leave.cloned().collect(),
                        enter: wanted.map(|w| (w, doubled(ASK_FIRST, at.failures, ASK_LONGEST))),
                    });
                }
                // Without room, the end of a visit starts the next round.
                Some(when) if when > now => next = Some(next.map_or(when, |n| n.min(when))),
                _ => {}
            }
        }
        (visits, next)
    }

    fn visited(&mut self, visit: &Visit, visited: Visited, now: Instant) {
        let Some(at) = (self.at.get_mut(&visit.peer)).filter(|at| at.session == visit.session)
        else {
            return;
        };
        at.busy = false;
        at.held.retain(|held| !visited.left.contains(held));
        if let (Some((wanted, _)), Some(answer)) = (&visit.enter, &visited.answer) {
            at.learn(&wanted.subnet, answer);
        }
        if visit.generation != self.generation {
            at.start_over(now);
        } else if visit.enter.is_none() {
            // Once is enough: a peer that does not answer drops the attachment
            // with the session.
            self.at.remove(&visit.peer);
        } else if let Some(answer) = visited.answer {
            at.doubted = at.told_out && answer.is_ok();
            at.answered(answer, now);
            if std::mem::take(&mut at.told_out) {
                at.look_again(now);
            }
        }
    }

    /// From now on, `wanted`.
    fn change(&mut self, wanted: Option<(SubnetCredentialSet, SubnetRef)>, now: Instant) {
        self.generation += 1;
        self.wanted = wanted.map(|(set, subnet)| Wanted {
            set: Arc::new(set),
            subnet,
        });
        self.at.values_mut().for_each(|at| at.start_over(now));
    }

    fn ask_again(&mut self, peer: u64, now: Instant) {
        if let Some(at) = self.at.get_mut(&peer) {
            if at.busy {
                at.told_out = true;
                return;
            }
            at.answer = None;
            at.doubted = false;
            at.look_again(now);
        }
    }

    /// Whether `peer` may give an answer on `session` before `until`.
    fn may_answer(&self, peer: u64, session: u64, until: Instant) -> bool {
        match self.at.get(&peer).filter(|at| at.session == session) {
            Some(at) => at.busy || at.next.is_some_and(|next| next <= until),
            // A new session: the visit is about to start.
            None => true,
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
        state.change(Some((set, subnet)), Instant::now());
        self.on.store(true, Ordering::Release);
        drop(state);
        self.changed();
    }

    /// Want nothing more, and leave where this node is. `false` if nothing was
    /// wanted.
    fn stop(&self) -> bool {
        let mut state = self.state.lock();
        self.on.store(false, Ordering::Release);
        let wanted = state.wanted.is_some();
        if wanted {
            state.change(None, Instant::now());
        }
        drop(state);
        self.changed();
        wanted
    }

    fn changed(&self) {
        let _ = self.changed.send(());
        self.wake.notify_one();
    }

    /// Whether there is anything to do at a peer.
    fn is_busy(&self) -> bool {
        self.is_on() || !self.state.lock().at.is_empty()
    }

    /// Returns when this node has left everywhere, or wants something again.
    async fn left(&self) {
        let mut changed = self.changed.subscribe();
        while !self.is_on() && self.is_busy() && changed.changed().await.is_ok() {}
    }

    /// Returns a while after something else was wanted than at `generation`.
    /// By then what was sent before has arrived, or never will.
    async fn is_past(&self, generation: u64) {
        let mut changed = self.changed.subscribe();
        while self.state.lock().generation == generation && changed.changed().await.is_ok() {}
        tokio::time::sleep(ASK_FIRST).await;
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

    /// The last answer of `peer`, and whether it is doubted.
    fn answer(&self, peer: u64, session: u64) -> Option<(Result<(), SubnetAdmissionError>, bool)> {
        let state = self.state.lock();
        let at = state.at.get(&peer).filter(|at| at.session == session)?;
        at.answer.clone().map(|answer| (answer, at.doubted))
    }
}

impl MeshNode {
    /// Stay attached to `subnet` at every peer this node has a session with,
    /// now and later, by presenting `set` there. It replaces what an earlier
    /// call asked for: this node leaves that subnet first, also where it is
    /// then refused. It replaces any attachment made with
    /// [`Self::present_subnet_credentials`] as well.
    ///
    /// `set` reaches every native peer that knows the subnet's authority.
    /// Needs a node that was started.
    pub fn stay_in_subnet(&self, set: SubnetCredentialSet, subnet: SubnetRef) {
        self.subnet_stay.want(set, subnet);
    }

    /// Stop [`Self::stay_in_subnet`] and withdraw from the peers. Returns
    /// whether it was on.
    pub async fn leave_subnet(&self) -> bool {
        let was_on = self.subnet_stay.stop();
        if was_on {
            let _ = tokio::time::timeout(LEAVE_WITHIN, self.subnet_stay.left()).await;
        }
        was_on
    }

    /// Wait until `peer` admits this node to the subnet of
    /// [`Self::stay_in_subnet`]. Ends early if the peer refuses the
    /// credentials, and not if it refuses one exchange, which is repeated.
    pub async fn wait_in_subnet(
        &self,
        peer: u64,
        within: Duration,
    ) -> Result<(), SubnetAdmissionError> {
        use SubnetAdmissionError::Timeout;
        let ends = |answer: &_, doubted| !doubted && is_final(answer);
        self.subnet_answer(peer, within, ends)
            .await
            .unwrap_or(Err(Timeout))
    }

    /// Before a protected call: if this node is just attaching at `peer`,
    /// give that the time it needs. Whatever comes of it, the call goes ahead,
    /// and at once if nothing can come of it in time.
    /// A browser is never asked, so there is nothing to wait for.
    pub(in crate::adapter::net) async fn settle_in_subnet(&self, peer: u64, within: Duration) {
        if self.subnet_stay.is_on() && self.peers.get(&peer).is_some_and(|p| p.is_native()) {
            let within = within.min(CALL_WAITS);
            let until = Instant::now() + within;
            let can_come = self.peer_session_id(peer).is_some_and(|session| {
                (self.subnet_stay.state.lock()).may_answer(peer, session, until)
            });
            if can_come {
                let _ = self.subnet_answer(peer, within, |_, _| true).await;
            }
        }
    }

    async fn subnet_answer(
        &self,
        peer: u64,
        within: Duration,
        ends: impl Fn(&Result<(), SubnetAdmissionError>, bool) -> bool,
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
            if let Some((answer, _)) = answer.filter(|(answer, doubted)| ends(answer, *doubted)) {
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
    /// failure verdict drops attachments, and so does a revocation of others,
    /// and the session can outlive both.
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
        let contexts = self.subnet_contexts.clone();
        let (shutdown, notify) = (self.shutdown.clone(), self.shutdown_notify.clone());
        tokio::spawn(async move {
            let shutting_down = notify.notified();
            tokio::pin!(shutting_down);
            shutting_down.as_mut().enable();
            while !shutdown.load(Ordering::Acquire) {
                let next = match weak.upgrade() {
                    Some(node) if stay.is_busy() => node.subnet_stay_round(),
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
                    _ = contexts.any_dropped() => {
                        if let Some(node) = weak.upgrade() {
                            node.tell_dropped(contexts.take_dropped());
                        }
                    }
                    _ = sessions.attach_wake.notified() => {}
                    _ = pause => {}
                    _ = &mut shutting_down => return,
                }
            }
        });
    }

    fn tell_dropped(self: &Arc<Self>, peers: Vec<u64>) {
        for peer in peers {
            let weak = Arc::downgrade(self);
            self.short_tasks.spawn(async move {
                for pause in TELL_AFTER {
                    tokio::time::sleep(pause).await;
                    let Some(node) = weak.upgrade() else {
                        return;
                    };
                    node.tell_if_unattached(peer).await;
                }
            });
        }
    }

    fn subnet_stay_round(self: &Arc<Self>) -> Option<Instant> {
        let native = self.peers.iter().filter(|peer| peer.is_native());
        let sessions = native.map(|peer| (peer.node_id, peer.session.session_id()));
        // What reaches a peer before it has installed the session is lost.
        // `peer_is_ready` says when.
        let ready =
            sessions.filter(|&(peer, session)| !self.first_inbound_push.owes(peer, session));
        let sessions = ready.collect();
        let (visits, next) = self
            .subnet_stay
            .state
            .lock()
            .round(&sessions, Instant::now());
        if !self.subnet_stay.is_on() {
            // It may have left the last peer.
            let _ = self.subnet_stay.changed.send(());
        }
        for visit in visits {
            let weak = Arc::downgrade(self);
            self.short_tasks.spawn(async move {
                let Some(node) = weak.upgrade() else {
                    return;
                };
                let visited = node.visit_for_subnet(&visit).await;
                let stay = &node.subnet_stay;
                (stay.state.lock()).visited(&visit, visited, Instant::now());
                stay.changed();
            });
        }
        next
    }

    async fn visit_for_subnet(&self, visit: &Visit) -> Visited {
        let stay = &self.subnet_stay;
        let mut left = Vec::new();
        for subnet in &visit.leave {
            let gone = self.withdraw_own_subnet_admission(visit.peer, subnet, ASK_FIRST);
            if gone.await.is_ok() {
                left.push(subnet.clone());
            }
        }
        let answer = match &visit.enter {
            Some((wanted, budget)) if stay.state.lock().generation == visit.generation => {
                let answer = tokio::select! {
                    biased;
                    answer = self.present_subnet_credentials(
                        visit.peer,
                        &wanted.set,
                        wanted.subnet.clone(),
                        SubnetRights::ATTACH,
                        *budget,
                    ) => answer,
                    () = stay.is_past(visit.generation) => Err(SubnetAdmissionError::Timeout),
                };
                if let Err(why) = &answer {
                    tracing::debug!(peer = format!("{:#x}", visit.peer), %why, "not attached");
                }
                Some(answer)
            }
            _ => None,
        };
        Visited { left, answer }
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::identity::EntityKeypair;
    use super::super::super::subnet::{SubnetGrant, TopologySubnetId};
    use super::*;

    const PEER: u64 = 7;

    fn subnet(path: u8) -> SubnetRef {
        SubnetRef {
            authority: EntityKeypair::from_bytes([3; 32]).entity_id().clone(),
            path: TopologySubnetId::new(&[path]),
        }
    }

    fn wish(path: u8) -> Option<(SubnetCredentialSet, SubnetRef)> {
        let (root, subnet) = (EntityKeypair::from_bytes([3; 32]), subnet(path));
        let subject = EntityKeypair::from_bytes([4; 32]).entity_id().clone();
        let (at, rights) = (subnet.path, SubnetRights::ATTACH);
        let authority = subnet.authority.clone();
        let grant = SubnetGrant::try_issue(&root, authority, at, 0, subject, rights, 1, 1, 60);
        Some((SubnetCredentialSet::Direct(grant.expect("a grant")), subnet))
    }

    struct Node {
        state: State,
        sessions: HashMap<u64, u64>,
        now: Instant,
    }

    impl Node {
        fn new() -> Self {
            Self {
                state: State::default(),
                sessions: HashMap::from([(PEER, 1)]),
                now: Instant::now(),
            }
        }

        fn wants(&mut self, wish: Option<(SubnetCredentialSet, SubnetRef)>) {
            self.state.change(wish, self.now);
        }

        /// What it does next: the subnets it leaves, and the one it enters.
        fn next(&mut self) -> Option<Visit> {
            let (mut visits, _) = self.state.round(&self.sessions, self.now);
            assert!(visits.len() <= 1, "one peer, one visit");
            visits.pop()
        }

        fn ends(&mut self, visit: &Visit, answer: Option<Result<(), SubnetAdmissionError>>) {
            let left = visit.leave.clone();
            self.state
                .visited(visit, Visited { left, answer }, self.now);
        }
    }

    fn does(visit: &Visit) -> (Vec<SubnetRef>, Option<SubnetRef>) {
        let enters = visit.enter.as_ref().map(|(w, _)| w.subnet.clone());
        (visit.leave.clone(), enters)
    }

    #[test]
    fn nothing_starts_at_a_peer_before_the_last_thing_ended() {
        let mut node = Node::new();
        node.wants(wish(1));
        let first = node.next().expect("asks");
        node.wants(wish(2));
        assert!(node.next().is_none(), "the first may still arrive");
        // It did, and this node is where it does not want to be any more.
        node.ends(&first, Some(Ok(())));
        let second = node.next().expect("asks for the other");
        assert_eq!(does(&second), (vec![subnet(1)], Some(subnet(2))));
        node.wants(None);
        assert!(node.next().is_none());
        node.ends(&second, Some(Err(SubnetAdmissionError::Timeout)));
        let last = node.next().expect("leaves where it may be");
        assert_eq!(does(&last), (vec![subnet(2)], None));
        node.ends(&last, None);
        assert!(node.next().is_none() && node.state.at.is_empty(), "gone");
    }

    #[test]
    fn a_node_leaves_only_where_it_may_be() {
        use SubnetAdmissionError::{Refused, Timeout};
        for (answer, leaves) in [
            (Ok(()), true),
            (Err(Timeout), true),
            (Err(Refused(SubnetAuthError::WrongChallenge)), true),
            (Err(Refused(SubnetAuthError::Expired)), false),
        ] {
            let mut node = Node::new();
            node.wants(wish(1));
            let visit = node.next().expect("asks");
            node.ends(&visit, Some(answer.clone()));
            node.wants(None);
            assert_eq!(node.next().is_some(), leaves, "after {answer:?}");
        }
    }

    #[test]
    fn a_wait_ends_with_what_the_peer_says_about_the_credentials() {
        use SubnetAdmissionError::{NoSession, Refused, Timeout};
        for (answer, ends) in [
            (Ok(()), true),
            (Err(Refused(SubnetAuthError::Expired)), true),
            (Err(Refused(SubnetAuthError::UnknownAuthority)), true),
            (Err(Refused(SubnetAuthError::WrongChallenge)), false),
            (Err(Refused(SubnetAuthError::WrongSession)), false),
            (Err(Timeout), false),
            (Err(NoSession), false),
        ] {
            assert_eq!(is_final(&answer), ends, "{answer:?}");
        }
    }

    /// New credentials for the same subnet: no gap, and a refusal of them does
    /// not mean that it is out.
    #[test]
    fn a_renewal_leaves_nothing() {
        let mut node = Node::new();
        node.wants(wish(1));
        let visit = node.next().expect("asks");
        node.ends(&visit, Some(Ok(())));
        node.wants(wish(1));
        let visit = node.next().expect("presents the new ones");
        assert_eq!(does(&visit), (vec![], Some(subnet(1))));
        let refused = SubnetAdmissionError::Refused(SubnetAuthError::Expired);
        node.ends(&visit, Some(Err(refused)));
        node.wants(None);
        let visit = node.next().expect("is still there");
        assert_eq!(does(&visit), (vec![subnet(1)], None));
    }

    /// The peer's word that it holds nothing may be older than its answer.
    /// Until this node asks again, calls go by the answer.
    ///
    /// RED when the answer was dropped at once: for up to a second every call
    /// waited for a visit that had not started.
    #[test]
    fn a_call_does_not_wait_for_a_visit_that_is_not_due() {
        let answer = |node: &Node| node.state.at[&PEER].answer.clone();
        let soon = |node: &Node| {
            let until = node.now + CALL_WAITS;
            node.state.may_answer(PEER, node.sessions[&PEER], until)
        };
        let mut node = Node::new();
        node.wants(wish(1));
        assert!(soon(&node), "before the first visit");
        let visit = node.next().expect("asks");
        assert!(soon(&node), "during it");
        node.state.ask_again(PEER, node.now);
        node.ends(&visit, Some(Ok(())));
        assert!(matches!(answer(&node), Some(Ok(()))), "it was let in");
        assert!(node.state.at[&PEER].doubted, "but asks again");
        assert!(node.next().is_none(), "later");

        node.now += AGAIN_AT_MOST_EVERY;
        let visit = node.next().expect("asks again");
        assert!(answer(&node).is_none() && soon(&node), "calls wait for it");
        node.ends(&visit, Some(Ok(())));
        assert!(!node.state.at[&PEER].doubted);

        // Told so while nothing is under way, it is out. A call waits only if
        // the visit starts while it does.
        node.state.ask_again(PEER, node.now);
        assert!(answer(&node).is_none() && !soon(&node));
        node.now += AGAIN_AT_MOST_EVERY - CALL_WAITS;
        assert!(soon(&node));
    }

    #[test]
    fn a_new_session_starts_with_no_attachment() {
        let mut node = Node::new();
        node.wants(wish(1));
        let old = node.next().expect("asks");
        node.sessions.insert(PEER, 2);
        let new = node.next().expect("asks on the new session");
        node.ends(&old, Some(Ok(())));
        assert!(node.next().is_none(), "the old answer ended nothing");
        node.ends(&new, Some(Ok(())));
        node.sessions.clear();
        node.wants(None);
        assert!(node.next().is_none() && node.state.at.is_empty());
    }
}
