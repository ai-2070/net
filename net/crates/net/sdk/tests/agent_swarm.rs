// SPDX-License-Identifier: MIT OR Apache-2.0
//! The `agent_swarm` example's own module, live over loopback UDP, so the
//! example cannot drift from what is asserted here.
//!
//! * agents reach each other within a cell and between cells, one at a time
//!   and as a room, and a message names the sender the hub verified;
//! * an expelled agent's open stream ends, it cannot come back, it is heard
//!   and hears no more, and everyone else stays;
//! * a withdrawn permission is refused while the holder's others still work;
//! * withdrawing the permission to talk ends the stream too;
//! * hundreds are revoked in one go.

#![cfg(all(feature = "net", feature = "cortex"))]

#[path = "../examples/agent_swarm/swarm.rs"]
#[allow(dead_code)]
mod swarm;

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use futures::FutureExt;
use net_sdk::error::SdkError;
use net_sdk::identity::Identity;
use net_sdk::org::types::{CoarseAdmissionReason, DispatcherScope, OrgDispatcherGrant, OrgKeypair};
use net_sdk::org::OrgSdkError;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use swarm::{Agent, Harness, Heard, Left, Say, Swarm, To};

const PATIENCE: Duration = Duration::from_secs(20);
const ROOM: &str = "room";

/// Reports what it hears and answers nothing.
struct Ear(mpsc::UnboundedSender<Heard>);

impl Harness for Ear {
    fn answer<'a>(&'a mut self, heard: &'a Heard) -> BoxFuture<'a, Option<String>> {
        let _ = self.0.send(heard.clone());
        async { None }.boxed()
    }
}

struct Member {
    agent: Arc<Agent>,
    says: mpsc::Sender<Say>,
    hears: mpsc::UnboundedReceiver<Heard>,
    task: JoinHandle<Left>,
}

impl Member {
    async fn join(swarm: &Swarm, cell: u16) -> Self {
        let admitted = swarm.admit(cell).await.expect("admit");
        let agent = Arc::new(swarm.join(admitted).await.expect("join"));
        let (says, outbox) = mpsc::channel(16);
        let (ear, hears) = mpsc::unbounded_channel();
        let me = agent.clone();
        let task = tokio::spawn(async move { me.run(ROOM, Ear(ear), outbox).await });
        let member = Self {
            agent,
            says,
            hears,
            task,
        };
        until("the agent is seated", || member.agent.seated()).await;
        member
    }

    async fn say(&self, to: To, text: &str) {
        let text = text.into();
        let say = Say { to, text, left: 1 };
        self.says.send(say).await.expect("still running");
    }

    async fn tell(&self, other: &Member, text: &str) {
        self.say(To::Agent(other.agent.address), text).await;
    }

    async fn hear(&mut self) -> Heard {
        let heard = tokio::time::timeout(PATIENCE, self.hears.recv()).await;
        heard.expect("heard in time").expect("still running")
    }

    async fn left(self) -> Left {
        let left = tokio::time::timeout(PATIENCE, self.task).await;
        left.expect("left in time").expect("no panic")
    }
}

async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < deadline, "not in time: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agents_talk_within_and_between_cells() {
    let swarm = Swarm::new(2).await.expect("hubs");
    let a = Member::join(&swarm, 0).await;
    let mut b = Member::join(&swarm, 0).await;
    let mut c = Member::join(&swarm, 1).await;

    a.tell(&b, "near").await;
    let heard = b.hear().await;
    assert_eq!((heard.from, &*heard.said.text), (a.agent.address, "near"));

    a.tell(&c, "far").await;
    let heard = c.hear().await;
    assert_eq!((heard.from, &*heard.said.text), (a.agent.address, "far"));

    // Longer than a packet, and every byte takes six in JSON.
    let long = "\u{1}".repeat(50_000) + "é";
    a.tell(&c, &long).await;
    assert!(c.hear().await.said.text == long);

    a.say(To::Room(ROOM.into()), "all").await;
    assert_eq!(b.hear().await.said.text, "all");
    assert_eq!(c.hear().await.said.text, "all");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expelled_agent_is_cut_off_and_the_rest_stay() {
    let swarm = Swarm::new(2).await.expect("hubs");
    let mut a = Member::join(&swarm, 0).await;
    let b = Member::join(&swarm, 1).await;
    let mut c = Member::join(&swarm, 1).await;
    b.tell(&a, "before").await;
    a.hear().await;

    let gone = b.agent.clone();
    let receipt = swarm
        .operator
        .expel(std::slice::from_ref(&gone.entity))
        .await;
    let receipt = receipt.expect("signed");
    assert_eq!((receipt.applied, receipt.pending), (2, vec![]));

    // Nothing was sent to it: its open stream ended by itself.
    assert_eq!(b.left().await, Left::Revoked);
    assert!(!swarm.hubs[1].hosts(gone.address));

    // A new attempt with the credentials it still holds.
    let (_says, outbox) = mpsc::channel(1);
    let (ear, _hears) = mpsc::unbounded_channel();
    let again = tokio::time::timeout(PATIENCE, gone.run(ROOM, Ear(ear), outbox)).await;
    assert_eq!(again.expect("in time"), Left::Revoked);
    let connected = gone.connect().await;
    assert!(
        matches!(connected, Err(SdkError::SessionRefused(_))),
        "{connected:?}"
    );
    gone.deploy("v1").await.expect_err("out of reach");
    assert!(swarm.hubs[1].deploys().is_empty());

    // Messages for it end at the hub, and the others still talk.
    let absent = &swarm.hubs[1].counts().absent;
    assert_eq!(absent.load(Relaxed), 0);
    a.say(To::Agent(gone.address), "still there?").await;
    until("the hub finds it absent", || absent.load(Relaxed) == 1).await;
    a.tell(&c, "after").await;
    assert_eq!(c.hear().await.said.text, "after");
    c.tell(&a, "yes").await;
    assert_eq!(a.hear().await.said.text, "yes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permission_is_withdrawn_alone() {
    let swarm = Swarm::new(1).await.expect("hubs");
    let mut a = Member::join(&swarm, 0).await;
    let mut b = Member::join(&swarm, 0).await;
    a.agent.deploy("v1").await.expect("permitted");

    let receipt = swarm.operator.withdraw(&[&a.agent.deploy]).await;
    assert_eq!(receipt.expect("signed").applied, 1);
    let refused = a.agent.deploy("v2").await;
    assert!(
        matches!(
            refused,
            Err(OrgSdkError::AdmissionDenied(CoarseAdmissionReason::Denied))
        ),
        "{refused:?}"
    );
    b.agent.deploy("v3").await.expect("still permitted");
    let deploys = swarm.hubs[0].deploys();
    let expected = [(a.agent.address, "v1"), (b.agent.address, "v3")];
    assert_eq!(deploys, expected.map(|(by, what)| (by, what.to_string())));

    // It still talks, on the stream it already had.
    a.tell(&b, "hello").await;
    assert_eq!(b.hear().await.said.text, "hello");
    b.tell(&a, "hello yourself").await;
    assert_eq!(a.hear().await.said.text, "hello yourself");

    let receipt = swarm.operator.withdraw(&[&a.agent.talk]).await;
    assert_eq!(receipt.expect("signed").applied, 1);
    assert_eq!(a.left().await, Left::Revoked);
    assert!(b.agent.seated());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hundreds_are_revoked_in_one_go() {
    const MANY: usize = 400;
    let swarm = Swarm::new(1).await.expect("hubs");
    let agent = Member::join(&swarm, 0).await;
    let other = Member::join(&swarm, 0).await;

    // The rest need not exist: what counts is how many are named.
    let mut members: Vec<_> = (0..MANY)
        .map(|_| Identity::generate().entity_id().clone())
        .collect();
    let org = OrgKeypair::generate();
    let grant = |member: &_| {
        let scope = DispatcherScope::Any;
        OrgDispatcherGrant::try_issue(&org, Clone::clone(member), scope, 3_600).expect("grant")
    };
    let grants: Vec<_> = members.iter().map(grant).collect();
    let mut permissions: Vec<_> = grants.iter().collect();
    permissions.push(&other.agent.talk);
    let receipt = swarm.operator.withdraw(&permissions).await.expect("signed");
    assert_eq!(receipt.pending, Vec::<String>::new());
    assert_eq!(other.left().await, Left::Revoked);

    members.push(agent.agent.entity.clone());
    let receipt = swarm.operator.expel(&members).await.expect("signed");
    assert_eq!(receipt.pending, Vec::<String>::new());
    assert_eq!(agent.left().await, Left::Revoked);
}
