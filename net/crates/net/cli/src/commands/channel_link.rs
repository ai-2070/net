//! A joined device's channel credential at runtime (NET_CLI_PLAN_V3 V3-2A
//! C3).
//!
//! The join delivered a chain `root → issuer → device` for one canonical
//! channel. Two distinct real paths use it, and status keeps them apart:
//!
//! - **subscribe**: the chain is presented to the issuing node (the
//!   publisher the signed offer names) on every new session and the
//!   publisher's ACK is what `subscribed: true` reports. The ACK is a
//!   routing fact about that node, not a proof of its full identity.
//! - **publish**: the chain is installed as this node's managed publish
//!   chain. It is *credential-ready* only while this node's own channel
//!   config trusts the chain's root (`channel serve` here); no root is ever
//!   installed implicitly. Whether a publish actually clears the local gate
//!   is the publisher application's observation, not this report's.
//!
//! `channel leave` records the departure durably first, then unsubscribes
//! (acknowledged) and removes exactly the installed chain incarnation,
//! evicting its tokens from the cache. If a publish credential for the
//! channel is still visible afterwards (another source this runtime does not
//! control), the stop is reported unconfirmed.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use net::adapter::net::identity::{TokenChain, TokenScope};
use net::adapter::net::MeshNode;
use net_sdk::enrollment::device::DeviceJoin;
use net_sdk::enrollment::invite::ChannelOffer;
use serde::Serialize;
use serde_json::{json, Value};

/// The durable record that this device left its channel relation (under the
/// state root). Kept apart from the join so the mesh membership is untouched.
pub(crate) const CHANNEL_LEFT_FILE: &str = "channel.left";

/// Retry pause after a refused or failed subscribe.
const SUBSCRIBE_RETRY_SECS: u64 = 5;

/// The channel credential a join delivered.
#[derive(Clone)]
pub(crate) struct ChannelCred {
    pub offer: ChannelOffer,
    pub chain: TokenChain,
}

impl ChannelCred {
    /// The join's channel credential, if it carries one.
    pub(crate) fn of(join: &DeviceJoin) -> Option<Self> {
        let offer = join.invite().channel()?.clone();
        let chain = join.bundle()?.channel_chain()?;
        Some(Self { offer, chain })
    }

    fn expires_at(&self) -> u64 {
        self.chain.tokens.last().map_or(0, |leaf| leaf.not_after)
    }

    fn subscribes(&self) -> bool {
        self.offer.rights.contains(TokenScope::SUBSCRIBE)
    }

    fn publishes(&self) -> bool {
        self.offer.rights.contains(TokenScope::PUBLISH)
    }
}

/// Live state of the channel relation, as `up`, `node status` and
/// `channel status` report it.
#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct ChannelLink {
    pub channel: String,
    pub rights: String,
    pub root: String,
    /// `active`, `left` or `expired`.
    pub state: String,
    pub expires_at: u64,
    /// The publisher's ACK of the full-chain subscribe on the current
    /// session (subscribe rights only; `None` while there is no session).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscribed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscribe_detail: Option<String>,
    /// ACKed subscribes after the start one (each new session).
    pub resubscribes: u64,
    /// The managed publish chain is installed (publish rights only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_installed: Option<bool>,
    /// Installed AND this node's config trusts the root: the local publish
    /// gate can pass. Not an observation of a publish.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_ready: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_detail: Option<String>,
    /// When a caller-requested publish last cleared this node's local gate
    /// with this credential installed (`channel publish`): live-active
    /// evidence, as opposed to readiness.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<u64>,
}

pub(crate) type SharedChannel = Arc<parking_lot::Mutex<ChannelLink>>;

/// One channel relation's lifecycle, shared by its supervisor ([`keep`])
/// and every leave of it.
///
/// A leave is a stop barrier for the credential's remote use (CLINK-02).
/// `left` alone was not one: [`keep`] checked it, then awaited the
/// subscribe, and a leave that recorded the departure, set `left` and got
/// its unsubscribe ACK inside that await was followed by the older pass's
/// fresh Subscribe, which restored the membership at the publisher while
/// the link reported `left`. Now [`keep`] holds `ops` across its subscribe
/// and gives the attempt up when a leave is signalled, and a leave sets
/// `left`, signals, and takes `ops` before it unsubscribes: every Subscribe
/// a pass sends is sent before the leave's Unsubscribe.
pub(crate) struct ChannelLife {
    left: AtomicBool,
    ops: tokio::sync::Mutex<()>,
    leaving: tokio::sync::Notify,
    /// Set before a supervisor pass sends a Subscribe. A pass that sees
    /// the leave after sending returns without recording `subscribed`,
    /// so a leave cannot rely on that flag alone to know whether the
    /// publisher may hold the membership (CLINK-02 review).
    subscribe_attempted: AtomicBool,
    #[cfg(test)]
    seam: parking_lot::Mutex<LifeSeam>,
}

/// Test seam for [`ChannelLife`]: a pause inside [`keep`]'s subscribe
/// attempt, before it sends, and the order remote operations were sent in.
#[cfg(test)]
#[derive(Default)]
struct LifeSeam {
    before_subscribe: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    after_subscribe: Option<Box<dyn FnOnce() + Send>>,
    sent: Vec<&'static str>,
}

impl ChannelLife {
    /// A relation, already left or not.
    pub(crate) fn new(left: bool) -> Self {
        Self {
            left: AtomicBool::new(left),
            ops: tokio::sync::Mutex::new(()),
            leaving: tokio::sync::Notify::new(),
            subscribe_attempted: AtomicBool::new(false),
            #[cfg(test)]
            seam: parking_lot::Mutex::new(LifeSeam::default()),
        }
    }

    /// Whether a leave has been recorded.
    pub(crate) fn is_left(&self) -> bool {
        self.left.load(Ordering::SeqCst)
    }

    /// Mark the relation left and stop any subscribe attempt in flight;
    /// `true` if it already was. Hold [`Self::quiesce`] before the remote
    /// stop.
    pub(crate) fn mark_left(&self) -> bool {
        let was = self.left.swap(true, Ordering::SeqCst);
        // A stored permit if no pass is waiting yet: the next attempt sees
        // it at once (and `left` before that).
        self.leaving.notify_one();
        was
    }

    /// Whether the publisher may hold this relation's subscription: it
    /// was recorded, or a supervisor pass sent a Subscribe whose outcome
    /// it did not record because a leave overtook it. A leave's remote
    /// stop is owed in either case.
    pub(crate) fn may_hold_subscription(&self, link: &SharedChannel) -> bool {
        link.lock().subscribed == Some(true) || self.subscribe_attempted.load(Ordering::SeqCst)
    }

    /// Wait until no supervisor pass is using the credential remotely.
    pub(crate) async fn quiesce(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.ops.lock().await
    }

    #[cfg(test)]
    fn sent(&self, op: &'static str) {
        self.seam.lock().sent.push(op);
    }

    #[cfg(not(test))]
    fn sent(&self, _op: &'static str) {}

    #[cfg(test)]
    async fn before_subscribe(&self) {
        let pause = self.seam.lock().before_subscribe.take();
        if let Some((paused, resume)) = pause {
            paused.notify_one();
            let _ = tokio::time::timeout(Duration::from_millis(200), resume.notified()).await;
        }
    }

    #[cfg(not(test))]
    async fn before_subscribe(&self) {}

    #[cfg(test)]
    fn after_subscribe(&self) {
        let hook = self.seam.lock().after_subscribe.take();
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(not(test))]
    fn after_subscribe(&self) {}
}

/// Per-runtime bookkeeping for [`keep`].
pub(crate) struct ChannelTrack {
    /// The session the chain was last ACKed on.
    pub on: Option<u64>,
    retry_at: u64,
    /// The relation's lifecycle; `channel leave` marks it.
    pub life: Arc<ChannelLife>,
}

impl ChannelTrack {
    pub(crate) fn new(on: Option<u64>, life: Arc<ChannelLife>) -> Self {
        Self {
            on,
            retry_at: 0,
            life,
        }
    }
}

/// The recorded channel departure, if this device left its channel.
pub(crate) fn read_left(state_root: &Path) -> Option<Value> {
    let bytes = std::fs::read(state_root.join(CHANNEL_LEFT_FILE)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Record the join relation's channel departure (see [`read_left`]):
/// `Some(prior)` if it was already recorded.
pub(crate) fn record_join_left(
    state_root: &Path,
    channel: &str,
    at: u64,
) -> Result<Option<u64>, String> {
    if let Some(prior) = read_left(state_root) {
        return Ok(Some(prior["left_at"].as_u64().unwrap_or(0)));
    }
    record_left(state_root, channel, at)
        .map(|()| None)
        .map_err(|e| e.to_string())
}

fn record_left(state_root: &Path, channel: &str, at: u64) -> std::io::Result<()> {
    use std::io::Write as _;
    let path = state_root.join(CHANNEL_LEFT_FILE);
    let tmp = path.with_extension("left-tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(
            json!({ "channel": channel, "left_at": at })
                .to_string()
                .as_bytes(),
        )?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &path)
}

/// Whether this node's own config for exactly `offer.channel` trusts
/// `offer.root` (a prefix entry or another name never counts).
pub(crate) fn locally_trusted(node: &MeshNode, offer: &ChannelOffer) -> bool {
    node.channel_configs().is_some_and(|registry| {
        registry
            .get_by_name(offer.channel.as_str())
            .is_some_and(|config| {
                config.channel_id.name() == &offer.channel
                    && config.token_roots.contains(&offer.root)
            })
    })
}

fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// First use at `up`: install the publish chain, and subscribe once when
/// attached. A left or expired credential is reported, never used.
pub(crate) async fn start(
    node: &MeshNode,
    cred: &ChannelCred,
    left: bool,
    publisher: Option<u64>,
    wait: Duration,
) -> ChannelLink {
    let mut link = ChannelLink {
        channel: cred.offer.channel.as_str().to_string(),
        rights: super::channel::format_channel_rights(cred.offer.rights),
        root: hex::encode(cred.offer.root.as_bytes()),
        state: "active".to_string(),
        expires_at: cred.expires_at(),
        ..Default::default()
    };
    if left {
        link.state = "left".to_string();
        return link;
    }
    if now_unix() >= cred.expires_at() {
        link.state = "expired".to_string();
        return link;
    }
    if cred.publishes() {
        match node.install_publish_chain(&cred.offer.channel, cred.chain.clone()) {
            Ok(_) => {
                link.publish_installed = Some(true);
                link.publish_ready = Some(locally_trusted(node, &cred.offer));
                if link.publish_ready == Some(false) {
                    link.publish_detail = Some(format!(
                        "this node does not trust root {} for {}; run `net-mesh channel serve {} \
                         --token-root {}`",
                        link.root, link.channel, link.channel, link.root
                    ));
                }
            }
            Err(e) => {
                link.publish_installed = Some(false);
                link.publish_ready = Some(false);
                link.publish_detail = Some(e.to_string());
            }
        }
    }
    if cred.subscribes() {
        match publisher {
            Some(publisher) => {
                let acked = subscribe(node, publisher, cred, wait).await;
                link.subscribed = Some(acked.is_ok());
                link.subscribe_detail = acked.err();
            }
            None => {
                link.subscribed = Some(false);
                link.subscribe_detail = Some("not attached".to_string());
            }
        }
    }
    link
}

async fn subscribe(
    node: &MeshNode,
    publisher: u64,
    cred: &ChannelCred,
    wait: Duration,
) -> Result<(), String> {
    match tokio::time::timeout(
        wait,
        node.subscribe_channel_with_chain(
            publisher,
            cred.offer.channel.clone(),
            cred.chain.clone(),
        ),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("the publisher did not answer".to_string()),
    }
}

/// One supervisor pass on `session` with the publisher: keep the full-chain
/// subscribe ACKed on this session, and publish readiness current.
pub(crate) async fn keep(
    node: &MeshNode,
    publisher: u64,
    session: u64,
    cred: &ChannelCred,
    track: &mut ChannelTrack,
    link: &SharedChannel,
    wait: Duration,
) {
    let life = track.life.clone();
    // Held for the whole pass: a leave waits for it before its remote stop.
    let _ops = life.quiesce().await;
    if life.is_left() || !refresh_local(node, cred, link) {
        return;
    }
    let now = now_unix();
    if cred.subscribes() && track.on != Some(session) && now >= track.retry_at {
        let attempt = async {
            life.before_subscribe().await;
            life.sent("subscribe");
            life.subscribe_attempted.store(true, Ordering::SeqCst);
            let acked = subscribe(node, publisher, cred, wait).await;
            life.after_subscribe();
            acked
        };
        // A leave signalled while this attempt is in flight stops it: if
        // the Subscribe was not sent yet it never is, and if it was, the
        // leave's Unsubscribe follows it (the leave waits for `_ops`).
        let acked = tokio::select! {
            biased;
            _ = life.leaving.notified() => return,
            acked = attempt => acked,
        };
        // A leave that raced this subscribe wins.
        if life.is_left() {
            return;
        }
        let mut l = link.lock();
        l.subscribed = Some(acked.is_ok());
        match acked {
            Ok(()) => {
                track.on = Some(session);
                l.subscribe_detail = None;
                l.resubscribes += 1;
            }
            Err(e) => {
                track.retry_at = now + SUBSCRIBE_RETRY_SECS;
                l.subscribe_detail = Some(e);
            }
        }
    }
}

/// Refresh the fields that derive from local time and this node's own
/// config: an active credential past its expiry becomes `expired`, and
/// publish readiness follows whether this node still trusts the root.
/// Returns whether the link is still active.
///
/// Called on every supervisor pass, with or without a live session
/// (CLINK-01): it used to run only inside [`keep`], which needs a
/// session, so a link whose publisher stayed unreachable kept reporting
/// `active` and `publish_ready: true` after its credential expired or
/// local trust was withdrawn.
pub(crate) fn refresh_local(node: &MeshNode, cred: &ChannelCred, link: &SharedChannel) -> bool {
    if link.lock().state != "active" {
        return false;
    }
    if now_unix() >= cred.expires_at() {
        let mut l = link.lock();
        l.state = "expired".to_string();
        l.subscribed = None;
        l.publish_ready = Some(false);
        return false;
    }
    if cred.publishes() && link.lock().publish_installed == Some(true) {
        let ready = locally_trusted(node, &cred.offer);
        let mut l = link.lock();
        l.publish_ready = Some(ready);
        if ready {
            l.publish_detail = None;
        }
    }
    true
}

/// A caller-requested publish on `channel` cleared the local gate.
pub(crate) fn published(link: &SharedChannel, channel: &str) {
    let mut l = link.lock();
    if l.channel == channel && l.state == "active" && l.publish_installed == Some(true) {
        l.published_at = Some(now_unix());
    }
}

/// There is no live session: no subscription holds. Local fields are
/// still refreshed ([`refresh_local`], CLINK-01).
pub(crate) fn lost_session(
    node: &MeshNode,
    cred: &ChannelCred,
    track: &mut ChannelTrack,
    link: &SharedChannel,
) {
    track.on = None;
    track.retry_at = 0;
    {
        let mut l = link.lock();
        if l.state == "active" && l.subscribed.is_some() {
            l.subscribed = None;
        }
    }
    if !track.life.is_left() {
        refresh_local(node, cred, link);
    }
}

/// Control op `channel_leave`: record the departure durably, then stop both
/// uses of the credential and report what was confirmed.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn leave(
    node: &MeshNode,
    cred: &ChannelCred,
    publisher: u64,
    life: &ChannelLife,
    link: &SharedChannel,
    wait: Duration,
    record: impl FnOnce(u64) -> Result<Option<u64>, String>,
) -> Value {
    let at = now_unix();
    // The durable owner records the departure first: `Some(prior)` when it
    // had already been recorded (idempotent), `None` when recorded now.
    match record(at) {
        Ok(Some(prior)) => {
            return json!({ "left": true, "newly_left": false, "left_at": prior });
        }
        Ok(None) => {}
        Err(e) => return json!({ "error": format!("the departure was not recorded: {e}") }),
    }
    life.mark_left();
    // No supervisor pass is mid-subscribe past this point (CLINK-02).
    let _ops = life.quiesce().await;
    let mut reply = json!({
        "left": true,
        "newly_left": true,
        "left_at": at,
        "channel": cred.offer.channel.as_str(),
    });
    if cred.subscribes() {
        life.sent("unsubscribe");
        let unsubscribed = match tokio::time::timeout(
            wait,
            node.unsubscribe_channel(publisher, cred.offer.channel.clone()),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("the publisher did not answer".to_string()),
        };
        reply["unsubscribed"] = json!(unsubscribed.is_ok());
        if let Err(e) = unsubscribed {
            reply["unsubscribe_detail"] = json!(e);
        }
    }
    if cred.publishes() {
        let removed = node.remove_publish_chain_if(&cred.offer.channel, &cred.chain.fingerprint());
        let still_held = node
            .publish_chain_fingerprint(&cred.offer.channel)
            .is_some()
            || node.token_cache().is_some_and(|cache| {
                cache
                    .get_for_action(
                        node.entity_id(),
                        TokenScope::PUBLISH,
                        cred.offer.channel.hash(),
                    )
                    .is_some()
            });
        reply["publish_removed"] = json!(removed);
        reply["publish_stop"] = json!(if still_held {
            "unconfirmed"
        } else {
            "confirmed"
        });
    }
    let mut l = link.lock();
    l.state = "left".to_string();
    l.subscribed = None;
    l.subscribe_detail = None;
    if cred.publishes() {
        l.publish_installed = Some(false);
        l.publish_ready = Some(false);
        l.publish_detail = None;
    }
    reply
}

#[cfg(test)]
mod tests {
    use super::*;
    use net::adapter::net::identity::{EntityKeypair, PermissionToken};
    use net_sdk::channel_issuer::ChannelLeafIssuer;

    const DAY: u64 = 24 * 60 * 60;

    /// E17/E26: publish leave removes exactly its managed chain and evicts
    /// its tokens; if another PUBLISH credential for this node remains in
    /// the cache (a source this runtime does not manage), the stop is
    /// reported `unconfirmed`, never `confirmed`.
    #[tokio::test]
    async fn publish_stop_is_unconfirmed_while_another_publish_source_remains() {
        for other_source in [false, true] {
            let root = EntityKeypair::generate();
            let operator = net_sdk::identity::Identity::generate();
            let device = net_sdk::identity::Identity::generate();
            let channel = net::adapter::net::channel::ChannelName::new("fleet.telemetry").unwrap();
            let grant = PermissionToken::try_issue(
                &root,
                operator.entity_id().clone(),
                TokenScope::PUBLISH.union(TokenScope::DELEGATE),
                channel.hash(),
                DAY,
                1,
            )
            .unwrap();
            let issuer = ChannelLeafIssuer::new(grant, (**operator.keypair()).clone()).unwrap();
            let chain = issuer
                .issue(device.entity_id(), TokenScope::PUBLISH)
                .unwrap();
            if other_source {
                // A direct root grant for this device, cached next to the chain.
                device
                    .install_token(
                        PermissionToken::try_issue(
                            &root,
                            device.entity_id().clone(),
                            TokenScope::PUBLISH,
                            channel.hash(),
                            DAY,
                            0,
                        )
                        .unwrap(),
                    )
                    .unwrap();
            }
            let mesh = net_sdk::MeshBuilder::new("127.0.0.1:0", &[0x51; 32])
                .unwrap()
                .identity(device.clone())
                .build()
                .await
                .unwrap();
            let cred = ChannelCred {
                offer: ChannelOffer {
                    channel: channel.clone(),
                    root: root.entity_id().clone(),
                    rights: TokenScope::PUBLISH,
                },
                chain,
            };
            let link = start(mesh.node(), &cred, false, None, Duration::from_secs(1)).await;
            assert_eq!(link.publish_installed, Some(true));
            let link: SharedChannel = Arc::new(parking_lot::Mutex::new(link));
            let left = ChannelLife::new(false);
            let reply = leave(
                mesh.node(),
                &cred,
                0,
                &left,
                &link,
                Duration::from_secs(1),
                |_| Ok(None),
            )
            .await;
            assert_eq!(reply["publish_removed"], true, "{reply}");
            assert_eq!(
                reply["publish_stop"],
                if other_source {
                    "unconfirmed"
                } else {
                    "confirmed"
                },
                "{reply}"
            );
            assert!(left.is_left());
        }
    }

    /// CLINK-01: with no session to the publisher, the supervisor's pass
    /// still refreshes publish readiness from this node's own trust.
    #[tokio::test]
    async fn readiness_refreshes_without_a_live_session() {
        let root = EntityKeypair::generate();
        let operator = net_sdk::identity::Identity::generate();
        let device = net_sdk::identity::Identity::generate();
        let channel = net::adapter::net::channel::ChannelName::new("fleet.status").unwrap();
        let grant = PermissionToken::try_issue(
            &root,
            operator.entity_id().clone(),
            TokenScope::PUBLISH.union(TokenScope::DELEGATE),
            channel.hash(),
            DAY,
            1,
        )
        .unwrap();
        let issuer = ChannelLeafIssuer::new(grant, (**operator.keypair()).clone()).unwrap();
        let chain = issuer
            .issue(device.entity_id(), TokenScope::PUBLISH)
            .unwrap();
        let mesh = net_sdk::MeshBuilder::new("127.0.0.1:0", &[0x53; 32])
            .unwrap()
            .identity(device.clone())
            .build()
            .await
            .unwrap();
        let cred = ChannelCred {
            offer: ChannelOffer {
                channel: channel.clone(),
                root: root.entity_id().clone(),
                rights: TokenScope::PUBLISH,
            },
            chain,
        };
        let registry = mesh
            .node()
            .channel_configs()
            .expect("the SDK installs a channel registry")
            .clone();
        registry.insert(
            net::adapter::net::channel::ChannelConfig::new(
                net::adapter::net::channel::ChannelId::new(channel.clone()),
            )
            .with_token_roots(vec![root.entity_id().clone()]),
        );
        let link = start(mesh.node(), &cred, false, None, Duration::from_secs(1)).await;
        assert_eq!(link.publish_ready, Some(true), "precondition: trusted");
        let link: SharedChannel = Arc::new(parking_lot::Mutex::new(link));

        // Offline, local trust is withdrawn.
        registry.remove_by_name(channel.as_str());
        let mut track = ChannelTrack::new(None, Arc::new(ChannelLife::new(false)));
        lost_session(mesh.node(), &cred, &mut track, &link);
        assert_eq!(
            link.lock().publish_ready,
            Some(false),
            "a supervisor pass without a session still refreshes readiness"
        );
        assert_eq!(link.lock().state, "active");
    }

    /// CLINK-02 review: a pass that sends its Subscribe and then sees the
    /// leave returns without recording `subscribed`; the relation still
    /// reports that the publisher may hold the subscription, so the
    /// whole-join leave unsubscribes it.
    #[tokio::test]
    async fn a_subscribe_overtaken_by_a_leave_still_owes_an_unsubscribe() {
        let root = EntityKeypair::generate();
        let operator = net_sdk::identity::Identity::generate();
        let device = net_sdk::identity::Identity::generate();
        let channel = net::adapter::net::channel::ChannelName::new("fleet.overtaken").unwrap();
        let grant = PermissionToken::try_issue(
            &root,
            operator.entity_id().clone(),
            TokenScope::SUBSCRIBE.union(TokenScope::DELEGATE),
            channel.hash(),
            DAY,
            1,
        )
        .unwrap();
        let issuer = ChannelLeafIssuer::new(grant, (**operator.keypair()).clone()).unwrap();
        let chain = issuer
            .issue(device.entity_id(), TokenScope::SUBSCRIBE)
            .unwrap();
        let mesh = net_sdk::MeshBuilder::new("127.0.0.1:0", &[0x54; 32])
            .unwrap()
            .identity(device.clone())
            .build()
            .await
            .unwrap();
        let cred = ChannelCred {
            offer: ChannelOffer {
                channel: channel.clone(),
                root: root.entity_id().clone(),
                rights: TokenScope::SUBSCRIBE,
            },
            chain,
        };
        let link: SharedChannel = Arc::new(parking_lot::Mutex::new(ChannelLink {
            channel: channel.as_str().to_string(),
            state: "active".to_string(),
            ..Default::default()
        }));
        let life = Arc::new(ChannelLife::new(false));
        assert!(!life.may_hold_subscription(&link));
        {
            let life2 = life.clone();
            life.seam.lock().after_subscribe = Some(Box::new(move || {
                life2.mark_left();
            }));
        }
        let mut track = ChannelTrack::new(None, life.clone());
        keep(
            mesh.node(),
            0xC11C_0003,
            1,
            &cred,
            &mut track,
            &link,
            Duration::from_millis(200),
        )
        .await;
        assert_eq!(link.lock().subscribed, None, "the pass did not record it");
        assert!(
            life.may_hold_subscription(&link),
            "a Subscribe was sent, so the leave owes an Unsubscribe"
        );
    }

    /// CLINK-02: a supervisor subscribe in flight when a leave arrives is
    /// never sent after the leave's unsubscribe.
    #[tokio::test]
    async fn an_in_flight_supervisor_subscribe_cannot_follow_a_leave() {
        let root = EntityKeypair::generate();
        let operator = net_sdk::identity::Identity::generate();
        let device = net_sdk::identity::Identity::generate();
        let channel = net::adapter::net::channel::ChannelName::new("fleet.alerts").unwrap();
        let grant = PermissionToken::try_issue(
            &root,
            operator.entity_id().clone(),
            TokenScope::SUBSCRIBE.union(TokenScope::DELEGATE),
            channel.hash(),
            DAY,
            1,
        )
        .unwrap();
        let issuer = ChannelLeafIssuer::new(grant, (**operator.keypair()).clone()).unwrap();
        let chain = issuer
            .issue(device.entity_id(), TokenScope::SUBSCRIBE)
            .unwrap();
        let mesh = net_sdk::MeshBuilder::new("127.0.0.1:0", &[0x52; 32])
            .unwrap()
            .identity(device.clone())
            .build()
            .await
            .unwrap();
        let cred = ChannelCred {
            offer: ChannelOffer {
                channel: channel.clone(),
                root: root.entity_id().clone(),
                rights: TokenScope::SUBSCRIBE,
            },
            chain,
        };
        // An active relation whose publisher (an unknown node: the remote
        // operations fail fast, which is fine — the order they are SENT in
        // is the property) has not ACKed this session.
        let link: SharedChannel = Arc::new(parking_lot::Mutex::new(ChannelLink {
            channel: channel.as_str().to_string(),
            state: "active".to_string(),
            ..Default::default()
        }));
        let life = Arc::new(ChannelLife::new(false));
        let (paused, resume) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        life.seam.lock().before_subscribe = Some((paused.clone(), resume.clone()));
        let mut track = ChannelTrack::new(None, life.clone());
        let publisher = 0xC11C_0002;

        let supervisor = keep(
            mesh.node(),
            publisher,
            1,
            &cred,
            &mut track,
            &link,
            Duration::from_millis(200),
        );
        let control = async {
            paused.notified().await;
            let reply = leave(
                mesh.node(),
                &cred,
                publisher,
                &life,
                &link,
                Duration::from_millis(200),
                |_| Ok(None),
            )
            .await;
            resume.notify_one();
            reply
        };
        let ((), reply) = tokio::join!(supervisor, control);
        assert_eq!(reply["newly_left"], true, "{reply}");

        let sent = life.seam.lock().sent.clone();
        let last_unsubscribe = sent.iter().rposition(|op| *op == "unsubscribe");
        assert!(
            last_unsubscribe.is_some(),
            "the leave unsubscribed: {sent:?}"
        );
        assert!(
            !sent[last_unsubscribe.unwrap()..].contains(&"subscribe"),
            "a Subscribe was sent after the leave's Unsubscribe: {sent:?}"
        );
        assert_eq!(link.lock().state, "left");
    }
}
