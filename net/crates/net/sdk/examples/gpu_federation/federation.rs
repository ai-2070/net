// SPDX-License-Identifier: MIT OR Apache-2.0
//! The federation itself: sites that front a cluster, and ingresses that call
//! them. Shared by the `gpu_federation` example and `tests/gpu_federation.rs`.
//!
//! A SITE is one Net node in front of one cluster. It serves one protected
//! streaming service per model (`infer.<model>`) and answers one question per
//! model: how soon could you start another request? It never exposes a single
//! GPU; picking one is the cluster scheduler's job, simulated here by
//! [`Scheduler`].
//!
//! An INGRESS is a Net node in the same organization. It makes one
//! `org.call_duplex` per request and contains no provider selection.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use net_sdk::capabilities::{
    CapabilityFilter, CapabilitySet, GpuInfo, GpuVendor, HardwareCapabilities, ModelCapability,
    ResourceLimits,
};
use net_sdk::gang::{IslandRecord, UnitSet};
use net_sdk::identity::Identity;
use net_sdk::mesh::{Mesh, MeshBuilder, NoiseStaticKey, SessionMembership};
use net_sdk::mesh_rpc::{RequestStreamTyped, RpcError, RpcStatus, ServeHandle};
use net_sdk::mesh_rpc_resilience::default_retryable;
use net_sdk::org::types::{
    CapabilityAuthorityId, CoarseAdmissionReason, DispatcherScope, GrantRights, GrantTargetScope,
    NodeAuthority, OrgAudienceSecret, OrgCapabilityGrant, OrgDispatcherGrant, OrgId, OrgKeypair,
    OrgMembershipCert, OwnerAudienceCredential,
};
use net_sdk::org::{OrgAccess, OrgCaller, OrgClient, OrgCredentials, OrgDuplexCall, OrgSdkError};
use net_sdk::sensing::{
    next_incarnation, CapabilityId, EvaluationRequest, FileIncarnation, ReadinessEvaluation,
    ReadinessEvaluator, ReadinessRegistration, SensedProvider, SensedViability, SensingQuery,
    SensingWatch, START_BOUND_EXCEEDED,
};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Certificates live for the length of a run.
const CREDENTIAL_TTL_SECS: u64 = 3600;
/// How long bring-up may take before it is reported as a failure.
const SETTLE: Duration = Duration::from_secs(45);
/// `NotReady` reason: the queue is full.
const REASON_FULL: u16 = 1;
/// `NotReady` reason: the wait is longer than this site advertises.
const REASON_QUEUEING: u16 = 2;
/// Prompt processing before the first token, once a slot is free.
const PREFILL: Duration = Duration::from_millis(20);
/// How much faster a site reads a prompt than it writes an answer.
const READS_FASTER: u32 = 25;
/// Tokens per streamed item.
const TOKENS_PER_CHUNK: u32 = 8;

/// The service name a model is served under.
pub fn service(model: &str) -> String {
    format!("infer.{model}")
}

/// The capability that service is discovered and sensed as.
fn capability(model: &str) -> String {
    format!("nrpc:{}", service(model))
}

// ---------------------------------------------------------------------------
// Wire types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InferRequest {
    /// The whole prompt: every earlier turn of a conversation is in it.
    pub tokens_in: u32,
    pub tokens_out: u32,
    /// Turns of one conversation share this. A site that still holds the
    /// conversation reads only what is new.
    #[serde(default)]
    pub conversation: Option<u64>,
    /// The client's request as JSON, for a site with a real [`Backend`]. It
    /// travels in pieces ([`Upload`]).
    #[serde(skip)]
    pub body: Option<String>,
}

/// Bytes of JSON per item, in both directions. An item may have 4 MiB, a body
/// more, and JSON inside JSON can double in size.
pub const PIECE_BYTES: usize = 1024 * 1024;
/// The longest body a site takes.
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// One item of a call's request. The first describes it and starts the body;
/// the rest continue the body.
#[derive(Debug, Serialize, Deserialize)]
struct Upload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request: Option<(InferRequest, usize)>,
    /// The longest wait the site may accept the request with, in
    /// milliseconds. Past it, the caller would rather choose again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    patience_ms: Option<u32>,
    piece: String,
}

impl Upload {
    fn split(request: &InferRequest) -> Vec<Self> {
        let mut rest = request.body.as_deref().unwrap_or_default();
        let mut first = Some((request.clone(), rest.len()));
        let mut items = Vec::new();
        while first.is_some() || !rest.is_empty() {
            let (piece, left) = rest.split_at(rest.floor_char_boundary(PIECE_BYTES));
            rest = left;
            items.push(Self {
                request: first.take(),
                patience_ms: None,
                piece: piece.into(),
            });
        }
        items
    }

    /// Read a whole request at the site, and the caller's patience.
    async fn join(
        mut items: RequestStreamTyped<Self>,
    ) -> Result<(InferRequest, Option<Duration>), String> {
        let mut next = async || match items.next().await {
            Some(item) => item.map_err(|e| e.to_string()),
            None => Err("the request ended early".to_string()),
        };
        let first = next().await?;
        let (mut request, size) = first.request.ok_or("the request has no beginning")?;
        if size > MAX_BODY_BYTES {
            return Err(format!("a body of {size} bytes is too long"));
        }
        let patience = first.patience_ms.map(|ms| Duration::from_millis(ms.into()));
        let mut body = first.piece;
        while body.len() < size {
            body.push_str(&next().await?.piece);
        }
        request.body = (size > 0).then_some(body);
        Ok((request, patience))
    }
}

/// One streamed item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InferEvent {
    /// The queue is full and no work was done, so the caller may call again.
    Busy { site: String },
    /// The wait is longer than the caller had reason to expect, and no work
    /// was done. It may call again, here or elsewhere.
    Later { site: String, wait_ms: u32 },
    /// The next tokens.
    Tokens { count: u32 },
    /// The next piece of a real server's answer, as the JSON it sent.
    /// `more`: the rest of it follows ([`PIECE_BYTES`]).
    Chunk {
        site: String,
        data: String,
        more: bool,
    },
    /// A real server found the request itself wrong. Another would too.
    Rejected { status: u16, body: String },
    /// The end of a complete answer.
    Done {
        site: String,
        tokens_out: u32,
        /// Prompt tokens the site still had cached and did not read again.
        cached: u32,
        /// How long the request queued there, in milliseconds.
        waited_ms: u32,
    },
}

/// What a site hands to the provider's own billing. Net settles nothing.
#[derive(Debug, Clone, Serialize)]
pub struct UsageRecord {
    pub site: String,
    pub model: String,
    /// The verified caller entity, hex.
    pub caller: String,
    pub tokens_in: u32,
    pub tokens_out: u32,
}

// ---------------------------------------------------------------------------
// A real cluster
// ---------------------------------------------------------------------------

/// Tokens a second for one request on an idle site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Speeds {
    /// Prompt tokens.
    pub reads: u32,
    /// Tokens of the answer.
    pub writes: u32,
}

/// How a site announces the speed at which it reads prompts for `model`. The
/// capability schema has a field for the answer's speed only.
fn reads_tag(model: &str) -> String {
    format!("reads-tokens-per-sec:{model}=")
}

/// What runs a site's requests in place of the simulated [`Scheduler`].
pub trait Backend: Send + Sync + 'static {
    /// How long a request sent now would wait. `None`: it would be refused.
    fn estimate(&self, model: &str) -> Option<Duration>;

    /// Run a request, or `None` when it is refused and no work was done.
    /// Dropping the stream cancels it.
    fn run(&self, model: &str, request: &InferRequest) -> Option<BoxStream<'static, Piece>>;

    /// How fast it reads and writes, when that is known.
    fn speeds(&self) -> Option<Speeds> {
        None
    }

    /// Call `changed` whenever estimates move for a reason other than a
    /// request that starts or ends here.
    fn on_change(&self, changed: Box<dyn Fn() + Send + Sync>);
}

/// What a [`Backend`]'s stream yields. It ends with one of the last three; a
/// stream that ends without has failed.
#[derive(Debug, Clone)]
pub enum Piece {
    Chunk(String),
    /// The answer is complete.
    End {
        tokens_in: u32,
        tokens_out: u32,
        cached: u32,
    },
    /// The request itself is wrong. At most [`PIECE_BYTES`] of body.
    Rejected {
        status: u16,
        body: String,
    },
    /// Nothing was done and another site may do better.
    Unavailable,
}

// ---------------------------------------------------------------------------
// The simulated cluster scheduler
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ModelSpec {
    pub name: &'static str,
    /// `None`: already loaded. `Some(d)`: loading it takes `d`.
    pub cold: Option<Duration>,
}

#[derive(Debug, Clone)]
pub struct SiteSpec {
    pub name: &'static str,
    pub region: &'static str,
    /// The site belongs to a partner organization, which serves its own members
    /// from it and grants ours the use of its models.
    pub partner: bool,
    pub gpu: &'static str,
    /// Give every model GPUs of its own instead of one pool for all.
    pub pool_per_model: bool,
    /// Concurrent requests a pool runs.
    pub slots: usize,
    pub tokens_per_sec: u32,
    /// Requests that may wait for a slot before the site answers `Busy`.
    pub queue: usize,
    /// The longest wait this site still calls ready.
    ///
    /// Callers rank ready sites by their estimates, so the default bound of two
    /// seconds is a good value: a site only drops out when callers would not
    /// want to wait for it.
    pub ready_within: Duration,
    pub models: Vec<ModelSpec>,
}

impl SiteSpec {
    /// Prompt tokens read per second.
    pub fn prompt_tokens_per_sec(&self) -> u32 {
        READS_FASTER * self.tokens_per_sec
    }

    /// Conversation tokens the site can keep.
    fn cache_tokens(&self) -> usize {
        25_000 * self.slots
    }
}

#[derive(Debug, Clone, Copy)]
enum Load {
    Cold(Duration),
    ReadyAt(Instant),
}

struct SchedulerState {
    /// When each slot is free again.
    free_at: Vec<Instant>,
    /// Start instants of admitted requests that have not started.
    waiting: Vec<Instant>,
    models: HashMap<&'static str, Load>,
    peak_waiting: usize,
    /// Conversations held, the least recently used first, with their tokens.
    cache: Vec<(u64, u32)>,
}

/// A FIFO scheduler with fixed slots and a fixed token rate.
///
/// Service time is known at admission, so a request's start is decided then
/// and no queue has to be run. A caller that hangs up keeps its reservation.
pub struct Scheduler {
    tokens_per_sec: u32,
    prompt_tokens_per_sec: u32,
    cache_tokens: usize,
    queue: usize,
    state: Mutex<SchedulerState>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket {
    pub start: Instant,
    /// When the prompt has been read and the first token is out.
    pub first_token: Instant,
    pub finish: Instant,
    /// Prompt tokens that were cached.
    pub cached: u32,
}

impl Scheduler {
    pub fn new(spec: &SiteSpec, now: Instant) -> Self {
        let models = spec
            .models
            .iter()
            .map(|m| (m.name, m.cold.map(Load::Cold).unwrap_or(Load::ReadyAt(now))))
            .collect();
        Self {
            tokens_per_sec: spec.tokens_per_sec,
            prompt_tokens_per_sec: spec.prompt_tokens_per_sec(),
            cache_tokens: spec.cache_tokens(),
            queue: spec.queue,
            state: Mutex::new(SchedulerState {
                free_at: vec![now; spec.slots],
                waiting: Vec::new(),
                models,
                peak_waiting: 0,
                cache: Vec::new(),
            }),
        }
    }

    /// When a request admitted at `now` would start, and on which slot.
    /// `None` when the queue is full or the model is not offered.
    fn plan(
        &self,
        state: &mut SchedulerState,
        model: &str,
        now: Instant,
    ) -> Option<(Instant, usize)> {
        state.waiting.retain(|start| *start > now);
        let model_ready = match *state.models.get(model)? {
            Load::Cold(load) => now + load,
            Load::ReadyAt(at) => at,
        };
        let (slot, free) = state
            .free_at
            .iter()
            .copied()
            .enumerate()
            .min_by_key(|(_, at)| *at)?;
        let start = free.max(model_ready).max(now);
        (start <= now || state.waiting.len() < self.queue).then_some((start, slot))
    }

    /// How long a new request would wait. `None` when it would be refused.
    pub fn estimate(&self, model: &str, now: Instant) -> Option<Duration> {
        let mut state = self.state.lock();
        self.plan(&mut state, model, now)
            .map(|(start, _)| start.saturating_duration_since(now))
    }

    /// [`Self::admit_request`] for one without a conversation.
    pub fn admit(&self, model: &'static str, tokens_out: u32, now: Instant) -> Option<Ticket> {
        let request = InferRequest {
            tokens_in: 0,
            tokens_out,
            conversation: None,
            body: None,
        };
        self.admit_request(model, &request, now)
    }

    /// Admit a request, or `None` when the queue is full.
    pub fn admit_request(
        &self,
        model: &'static str,
        request: &InferRequest,
        now: Instant,
    ) -> Option<Ticket> {
        let mut state = self.state.lock();
        let (start, slot) = self.plan(&mut state, model, now)?;
        let generate =
            Duration::from_secs_f64(f64::from(request.tokens_out) / f64::from(self.tokens_per_sec));
        let (reading, cached) = self.read_prompt(&mut state, request);
        let first_token = start + reading;
        let finish = first_token + generate;
        state.free_at[slot] = finish;
        if let Some(Load::Cold(load)) = state.models.get(model).copied() {
            state.models.insert(model, Load::ReadyAt(now + load));
        }
        if start > now {
            state.waiting.push(start);
            state.peak_waiting = state.peak_waiting.max(state.waiting.len());
        }
        Some(Ticket {
            start,
            first_token,
            finish,
            cached,
        })
    }

    /// The time to read `request`'s prompt, and the tokens of it cached. The
    /// conversation, answer included, is the most recently used from here on.
    fn read_prompt(&self, state: &mut SchedulerState, request: &InferRequest) -> (Duration, u32) {
        let Some(conversation) = request.conversation else {
            return (PREFILL, 0);
        };
        let held = state.cache.iter().position(|(id, _)| *id == conversation);
        let cached = held.map_or(0, |at| state.cache.remove(at).1);
        let unread = request.tokens_in.saturating_sub(cached);
        let tokens = request.tokens_in.saturating_add(request.tokens_out);
        state.cache.push((conversation, tokens));
        let total = |cache: &[(u64, u32)]| cache.iter().map(|(_, t)| *t as usize).sum::<usize>();
        while state.cache.len() > 1 && total(&state.cache) > self.cache_tokens {
            state.cache.remove(0);
        }
        let reading =
            Duration::from_secs_f64(f64::from(unread) / f64::from(self.prompt_tokens_per_sec));
        (PREFILL / 2 + reading, request.tokens_in - unread)
    }

    /// Unload a model, as the cluster might to make room. The next request
    /// for it waits `load`.
    pub fn evict(&self, model: &'static str, load: Duration) {
        self.state.lock().models.insert(model, Load::Cold(load));
    }

    /// Take requests for `model` from here on, once it has loaded.
    pub fn offer(&self, model: &ModelSpec, now: Instant) {
        let load = model.cold.map_or(Load::ReadyAt(now), Load::Cold);
        self.state.lock().models.insert(model.name, load);
    }

    /// Refuse every new request for `model`. Those admitted run on.
    pub fn withdraw(&self, model: &str) {
        self.state.lock().models.remove(model);
    }

    /// Busy slots as a fraction of all slots.
    pub fn load(&self, now: Instant) -> f32 {
        let state = self.state.lock();
        let busy = state.free_at.iter().filter(|at| **at > now).count();
        busy as f32 / state.free_at.len().max(1) as f32
    }

    pub fn peak_waiting(&self) -> usize {
        self.state.lock().peak_waiting
    }

    /// Models that are loaded right now.
    fn warm(&self, now: Instant) -> Vec<String> {
        let state = self.state.lock();
        let mut warm: Vec<String> = state
            .models
            .iter()
            .filter(|(_, load)| matches!(load, Load::ReadyAt(at) if *at <= now))
            .map(|(name, _)| format!("model:{name}"))
            .collect();
        warm.sort();
        warm
    }
}

/// Answers "could you start this within the asked bound?" from the scheduler's
/// state at the moment the answer is signed.
struct Readiness {
    scheduler: Arc<Scheduler>,
    backend: Option<Arc<dyn Backend>>,
    model: &'static str,
    ready_within: Duration,
}

impl ReadinessEvaluator for Readiness {
    fn evaluate(&self, request: &EvaluationRequest<'_>) -> ReadinessEvaluation {
        let wait = match &self.backend {
            Some(backend) => backend.estimate(self.model),
            None => self.scheduler.estimate(self.model, Instant::now()),
        };
        let Some(wait) = wait else {
            return ReadinessEvaluation::NotReady {
                reason: REASON_FULL,
                estimated_start: None,
            };
        };
        match request.work_latency.provider_start_within {
            Some(bound) if wait > bound => ReadinessEvaluation::NotReady {
                reason: START_BOUND_EXCEEDED,
                estimated_start: Some(wait),
            },
            _ if wait > self.ready_within => ReadinessEvaluation::NotReady {
                reason: REASON_QUEUEING,
                estimated_start: Some(wait),
            },
            _ => ReadinessEvaluation::Ready {
                estimated_start: Some(wait),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// The organization
// ---------------------------------------------------------------------------

/// Issues every member's credentials. In production this is `net org` and
/// `net node adopt`, run by an operator; no node holds the organization key.
pub struct Org {
    keypair: OrgKeypair,
    audience: OwnerAudienceCredential,
    psk: [u8; 32],
    dir: tempfile::TempDir,
    /// Every member so far.
    members: Mutex<HashMap<String, Pass>>,
    /// Whose members may connect to ours, and ours to them.
    partners: Vec<OrgId>,
}

/// What a partner hands over to share one model: the grant, and the key that
/// opens the announcements of whoever serves under it.
struct Shared {
    grant: OrgCapabilityGrant,
    key: [u8; OrgAudienceSecret::ENCODED_SIZE],
}

impl Shared {
    fn key(&self) -> Result<OrgAudienceSecret, Error> {
        Ok(OrgAudienceSecret::decode_config(&self.key)?)
    }
}

/// What makes a node a member of the organization: its identity, the network's
/// key, and what the organization signed for it. Whoever holds a pass is that
/// node, so it is a secret.
#[derive(Clone, Serialize, Deserialize)]
pub struct Pass {
    #[serde(with = "hex")]
    seed: Vec<u8>,
    #[serde(with = "hex")]
    psk: Vec<u8>,
    #[serde(with = "hex")]
    membership: Vec<u8>,
    #[serde(with = "hex")]
    audience: Vec<u8>,
    /// Lets it call the organization's services.
    #[serde(with = "hex")]
    dispatcher: Vec<u8>,
}

/// Bytes as text in a pass that is kept in a file.
mod hex {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(&bytes.iter().map(|b| format!("{b:02x}")).collect::<String>())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(from)?;
        let digits = text.as_bytes().chunks(2).map(std::str::from_utf8);
        digits
            .map(|pair| {
                let pair = pair.map_err(D::Error::custom)?;
                u8::from_str_radix(pair, 16).map_err(D::Error::custom)
            })
            .collect()
    }
}

impl Pass {
    fn identity(&self) -> Result<Identity, Error> {
        Ok(Identity::from_bytes(&self.seed)?)
    }

    pub fn node_id(&self) -> Result<u64, Error> {
        Ok(self.identity()?.entity_id().node_id())
    }

    /// The Unix times, in seconds, that it is good from and until.
    pub fn valid(&self) -> Result<std::ops::Range<u64>, Error> {
        let membership = OrgMembershipCert::from_bytes(&self.membership)?;
        Ok(membership.not_before..membership.not_after)
    }

    /// The key others dial it with.
    pub fn public_key(&self) -> Result<[u8; 32], Error> {
        let identity = self.identity()?;
        Ok(NoiseStaticKey::derive_from_identity(identity.keypair())?.public_key())
    }

    /// The node this pass is for, listening on `bind` and not yet started.
    /// `dir` is its own and outlives it: the same directory again is the same
    /// node after a restart.
    async fn enter(&self, dir: &Path, bind: &str, sensing: bool) -> Result<Mesh, Error> {
        let identity = self.identity()?;
        let entity = identity.entity_id().clone();
        let authority = dir.join("authority");
        if !authority.exists() {
            let cert = OrgMembershipCert::from_bytes(&self.membership)?;
            let audience = OwnerAudienceCredential::decode_config(&self.audience)?;
            NodeAuthority::adopt_with_audience(&authority, cert, &entity, 0, None, &audience)?;
        }
        let psk = self.psk.as_slice().try_into()?;
        let mut builder = MeshBuilder::new(bind, &psk)?.identity(identity);
        if sensing {
            // Readiness is ordered by a boot counter that has to outlive the
            // process, so it comes from a file.
            let mut boot = FileIncarnation::new(dir.join("sensing.boot"));
            builder = builder
                .enable_sensing()
                .sensing_incarnation(next_incarnation(&mut boot)?);
        }
        let mesh = builder.build().await?;
        mesh.install_org_authority(&authority)?;
        Ok(mesh)
    }

    /// The credentials that let it call the organization's services, and those
    /// `shared` with it.
    fn credentials(&self, shared: &HashMap<&'static str, Shared>) -> Result<OrgCredentials, Error> {
        let membership = OrgMembershipCert::from_bytes(&self.membership)?;
        let dispatcher = OrgDispatcherGrant::from_bytes(&self.dispatcher)?;
        let grants = shared.values().map(|s| s.grant.clone()).collect();
        let keys = shared.values().map(Shared::key).collect::<Result<_, _>>()?;
        Ok(OrgCredentials::new(membership, dispatcher, grants, keys)?)
    }
}

impl Org {
    pub fn new() -> Result<Self, Error> {
        let keypair = OrgKeypair::generate();
        let audience = OwnerAudienceCredential::generate(keypair.org_id());
        Ok(Self {
            keypair,
            audience,
            psk: rand::random(),
            dir: tempfile::tempdir()?,
            members: Mutex::new(HashMap::new()),
            partners: Vec::new(),
        })
    }

    /// A pass for a new member, good for `ttl_secs`.
    pub fn admit(&self, ttl_secs: u64) -> Result<Pass, Error> {
        let identity = Identity::generate();
        let entity = identity.entity_id().clone();
        let membership = OrgMembershipCert::try_issue(&self.keypair, entity.clone(), 1, ttl_secs)?;
        let dispatcher =
            OrgDispatcherGrant::try_issue(&self.keypair, entity, DispatcherScope::Any, ttl_secs)?;
        Ok(Pass {
            seed: identity.to_bytes().to_vec(),
            psk: self.psk.to_vec(),
            membership: membership.to_bytes(),
            audience: self.audience.encode_config().to_vec(),
            dispatcher: dispatcher.to_bytes(),
        })
    }

    /// The member called `name`, not yet started. The same name again is the
    /// same node after a restart.
    async fn member(&self, name: &str, sensing: bool) -> Result<(Mesh, Pass), Error> {
        let known = self.members.lock().get(name).cloned();
        let pass = match known {
            Some(pass) => pass,
            None => self.admit(CREDENTIAL_TTL_SECS)?,
        };
        self.members.lock().insert(name.into(), pass.clone());
        let dir = self.dir.path().join(name);
        std::fs::create_dir_all(&dir)?;
        let mesh = pass.enter(&dir, "127.0.0.1:0", sensing).await?;
        mesh.set_session_membership(SessionMembership::Members {
            partners: self.partners.clone(),
        });
        Ok((mesh, pass))
    }

    /// Let `partner` discover, call and sense `model` on every site this
    /// organization shares it from.
    fn share(&self, model: &str, partner: &Org) -> Result<Shared, Error> {
        let rights = GrantRights::DISCOVER
            .union(GrantRights::INVOKE)
            // Without this, the partner's calls take our sites in a fixed
            // order, however busy they are.
            .union(GrantRights::SENSE);
        let (grant, key) = OrgCapabilityGrant::try_issue(
            &self.keypair,
            partner.keypair.org_id(),
            CapabilityAuthorityId::for_tag(&capability(model)),
            rights,
            GrantTargetScope::AnyNodeOwnedBy(self.keypair.org_id()),
            CREDENTIAL_TTL_SECS,
        )?;
        let key = key.ok_or("a grant to discover comes with a key")?;
        Ok(Shared {
            grant,
            key: key.encode_config(),
        })
    }
}

// ---------------------------------------------------------------------------
// Distance
// ---------------------------------------------------------------------------

/// A UDP link to `target` that holds every datagram for `one_way`, in both
/// directions. Everything here shares one machine, so distance between
/// regions has to be made. Serves one client, the first to send.
pub struct SlowLink {
    /// The site it leads to.
    site: u64,
    /// The end that faces it.
    far: Arc<tokio::net::UdpSocket>,
    /// While set, every datagram is lost: a dead host or a cut cable.
    cut: Arc<AtomicBool>,
    /// Datagrams lost in ten thousand, at random and in both directions.
    pub loss: Arc<AtomicU64>,
    /// The end that faces the client.
    pub address: std::net::SocketAddr,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl SlowLink {
    pub async fn open(
        site: u64,
        target: std::net::SocketAddr,
        one_way: Duration,
    ) -> Result<Self, Error> {
        let cut = Arc::new(AtomicBool::new(false));
        let loss = Arc::new(AtomicU64::new(0));
        let near = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await?);
        let far = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await?);
        far.connect(target).await?;
        let address = near.local_addr()?;
        let client = Arc::new(OnceLock::new());
        let mut tasks = Vec::new();
        for outbound in [true, false] {
            let (held, mut due) = tokio::sync::mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
            let (from, to) = if outbound {
                (near.clone(), far.clone())
            } else {
                (far.clone(), near.clone())
            };
            let learned = client.clone();
            tasks.push(tokio::spawn(async move {
                let mut buffer = vec![0u8; 65_536];
                loop {
                    // An error here is a peer that is not up yet or is gone.
                    let Ok((size, source)) = from.recv_from(&mut buffer).await else {
                        continue;
                    };
                    if outbound {
                        let _ = learned.set(source);
                    }
                    if held
                        .send((Instant::now() + one_way, buffer[..size].to_vec()))
                        .is_err()
                    {
                        return;
                    }
                }
            }));
            let client = client.clone();
            let (lost, loss) = (cut.clone(), loss.clone());
            tasks.push(tokio::spawn(async move {
                // One delay for all, so arrival order is delivery order.
                while let Some((at, datagram)) = due.recv().await {
                    tokio::time::sleep_until(at.into()).await;
                    let unlucky = rand::random::<u64>() % 10_000 < loss.load(Ordering::Relaxed);
                    if unlucky || lost.load(Ordering::Relaxed) {
                        continue;
                    }
                    let _ = if outbound {
                        to.send(&datagram).await
                    } else if let Some(client) = client.get() {
                        to.send_to(&datagram, client).await
                    } else {
                        continue;
                    };
                }
            }));
        }
        Ok(Self {
            site,
            far,
            cut,
            loss,
            address,
            tasks,
        })
    }
}

impl Drop for SlowLink {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

// ---------------------------------------------------------------------------
// Site
// ---------------------------------------------------------------------------

struct SiteShared {
    spec: SiteSpec,
    /// The pool behind each model. Models may share one.
    pools: HashMap<&'static str, Arc<Scheduler>>,
    /// Runs the requests instead of `pools`, when the cluster is real.
    backend: Option<Arc<dyn Backend>>,
    /// Per model on offer.
    readiness: Mutex<HashMap<&'static str, ReadinessRegistration>>,
    /// Held while a request is checked and admitted, or two that arrive
    /// together both find the last slot free.
    door: Mutex<()>,
    /// Requests being served, per model.
    active: Mutex<HashMap<&'static str, usize>>,
    usage: Mutex<Vec<UsageRecord>>,
    served: Mutex<u64>,
    refused: Mutex<u64>,
}

impl SiteShared {
    /// How long a request for `model` would wait now.
    fn wait(&self, model: &str) -> Option<Duration> {
        match &self.backend {
            Some(backend) => backend.estimate(model),
            None => self.pools.get(model)?.estimate(model, Instant::now()),
        }
    }

    /// Take a request in with `admit`, or say why not: `Later` when it would
    /// wait longer than its caller's `patience`, `Busy` when `admit` refuses.
    fn admit<T>(
        &self,
        model: &str,
        patience: Option<Duration>,
        admit: impl FnOnce() -> Option<T>,
    ) -> Result<T, InferEvent> {
        let site = || self.spec.name.to_string();
        let _door = self.door.lock();
        let wait = self.wait(model);
        if let (Some(wait), Some(patience)) = (wait, patience) {
            if wait > patience {
                let wait_ms = wait.as_millis() as u32;
                let site = site();
                return Err(InferEvent::Later { site, wait_ms });
            }
        }
        admit().ok_or_else(|| {
            *self.refused.lock() += 1;
            InferEvent::Busy { site: site() }
        })
    }

    /// Tell sensing that the state of every pool moved.
    fn changed(&self) {
        for registration in self.readiness.lock().values() {
            registration.changed();
        }
    }

    /// Tell sensing that the state of `model`'s pool moved, for every model
    /// that shares it.
    fn pool_changed(&self, model: &str) {
        let Some(pool) = self.pools.get(model) else {
            return;
        };
        for (other, registration) in self.readiness.lock().iter() {
            if self.pools.get(other).is_some_and(|p| Arc::ptr_eq(p, pool)) {
                registration.changed();
            }
        }
    }

    /// Count a complete answer and hand its usage to billing.
    fn record(&self, model: &str, caller: &OrgCaller, tokens_in: u32, tokens_out: u32) {
        *self.served.lock() += 1;
        let caller = caller.entity.as_bytes().iter();
        self.usage.lock().push(UsageRecord {
            site: self.spec.name.to_string(),
            model: model.to_string(),
            caller: caller.map(|b| format!("{b:02x}")).collect(),
            tokens_in,
            tokens_out,
        });
    }
}

pub struct Site {
    mesh: Arc<Mesh>,
    shared: Arc<SiteShared>,
    access: OrgAccess,
    serves: Mutex<HashMap<&'static str, ServeHandle>>,
    pool_task: Option<tokio::task::JoinHandle<()>>,
}

impl Site {
    pub fn node(&self) -> &Mesh {
        &self.mesh
    }

    /// A site on its own machine, listening on `bind` and serving at once.
    /// Its cluster is simulated without a `backend`.
    pub async fn join(
        pass: &Pass,
        dir: &Path,
        bind: &str,
        spec: SiteSpec,
        backend: Option<Arc<dyn Backend>>,
    ) -> Result<Self, Error> {
        let mesh = pass.enter(dir, bind, true).await?;
        let mut site = Self::on(mesh, spec, &HashMap::new(), backend)?;
        site.start().await?;
        Ok(site)
    }

    /// A site on `mesh`, not yet started.
    fn on(
        mesh: Mesh,
        spec: SiteSpec,
        grants: &HashMap<&'static str, Shared>,
        backend: Option<Arc<dyn Backend>>,
    ) -> Result<Self, Error> {
        let access = if spec.partner {
            OrgAccess::SameOrgOrGranted
        } else {
            OrgAccess::SameOrg
        };
        let now = Instant::now();
        let mut pools = HashMap::new();
        if spec.pool_per_model {
            for model in &spec.models {
                let models = vec![model.clone()];
                let pool = SiteSpec {
                    models,
                    ..spec.clone()
                };
                pools.insert(model.name, Arc::new(Scheduler::new(&pool, now)));
            }
        } else {
            let pool = Arc::new(Scheduler::new(&spec, now));
            pools.extend(spec.models.iter().map(|m| (m.name, pool.clone())));
        }
        let shared = Arc::new(SiteShared {
            pools,
            backend,
            spec,
            readiness: Mutex::new(HashMap::new()),
            door: Mutex::new(()),
            active: Mutex::new(HashMap::new()),
            usage: Mutex::new(Vec::new()),
            served: Mutex::new(0),
            refused: Mutex::new(0),
        });

        let site = Self {
            mesh: Arc::new(mesh),
            shared,
            access,
            serves: Mutex::new(HashMap::new()),
            pool_task: None,
        };
        for model in &site.shared.spec.models {
            site.serve(model.name, grants)?;
        }
        if let Some(backend) = &site.shared.backend {
            let shared = Arc::downgrade(&site.shared);
            backend.on_change(Box::new(move || {
                if let Some(site) = shared.upgrade() {
                    site.changed();
                }
            }));
        }
        Ok(site)
    }

    fn serve(
        &self,
        model: &'static str,
        grants: &HashMap<&'static str, Shared>,
    ) -> Result<(), Error> {
        let readiness = self.mesh.sensing()?.provide(
            CapabilityId::new(capability(model)),
            Arc::new(Readiness {
                scheduler: self.shared.pools[model].clone(),
                backend: self.shared.backend.clone(),
                model,
                ready_within: self.shared.spec.ready_within,
            }),
        )?;
        self.shared.readiness.lock().insert(model, readiness);
        let site = self.shared.clone();
        let serve = self.mesh.serve_org_duplex(
            &service(model),
            self.access,
            move |caller: OrgCaller, items: RequestStreamTyped<Upload>, sink| {
                let site = site.clone();
                async move {
                    let (request, patience) = Upload::join(items).await?;
                    match site.backend.clone() {
                        Some(backend) => {
                            relay(site, backend, model, caller, request, patience, sink).await
                        }
                        None => infer(site, model, caller, request, patience, sink).await,
                    }
                }
            },
        )?;
        self.serves.lock().insert(model, serve);
        // Only now: the audience is sealed for services already served.
        if let Some(model) = grants
            .get(model)
            .filter(|_| self.access != OrgAccess::SameOrg)
        {
            let node = self.mesh.node();
            node.install_provider_grant_audience(model.grant.clone(), model.key()?)?;
        }
        Ok(())
    }

    /// Stop offering `model`: refuse new requests, finish those under way,
    /// then take the service down.
    pub async fn withdraw(&self, model: &'static str) -> Result<(), Error> {
        self.shared.pools[model].withdraw(model);
        self.shared.pool_changed(model);
        while self.shared.active.lock().get(model).is_some_and(|n| *n > 0) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.serves.lock().remove(model);
        self.shared.readiness.lock().remove(model);
        self.announce().await
    }

    /// Publish what this site offers now.
    pub async fn announce(&self) -> Result<(), Error> {
        self.mesh
            .announce_capabilities(self.public_capabilities())
            .await?;
        Ok(())
    }

    /// The static facts, on the public plane: region, GPU class, request
    /// slots, models. Nothing here changes with load.
    fn public_capabilities(&self) -> CapabilitySet {
        let spec = &self.shared.spec;
        let hardware =
            HardwareCapabilities::new().with_gpu(GpuInfo::new(GpuVendor::Nvidia, spec.gpu, 80));
        let offered = self.serves.lock();
        let models = spec.models.iter().filter(|m| offered.contains_key(m.name));
        let speeds = match &self.shared.backend {
            Some(backend) => backend.speeds(),
            None => Some(Speeds {
                reads: spec.prompt_tokens_per_sec(),
                writes: spec.tokens_per_sec,
            }),
        };
        models.fold(
            CapabilitySet::new()
                .with_hardware(hardware)
                .with_limits(ResourceLimits::new().with_max_concurrent(spec.slots as u32))
                .with_region_scope(spec.region),
            |caps, model| {
                let caps = match speeds {
                    Some(speeds) => {
                        caps.add_tag(format!("{}{}", reads_tag(model.name), speeds.reads))
                    }
                    None => caps,
                };
                caps.add_tag(format!("model:{}", model.name)).add_model(
                    ModelCapability::new(model.name, "demo")
                        .with_tokens_per_sec(speeds.map_or(0, |s| s.writes))
                        .with_loaded(model.cold.is_none()),
                )
            },
        )
    }

    async fn start(&mut self) -> Result<(), Error> {
        self.mesh.start()?;
        let public = self.public_capabilities();
        self.mesh.announce_capabilities(public).await?;
        self.publish_pool();
        Ok(())
    }

    /// Republish the GPU pool every second. Records expire after 30 s.
    fn publish_pool(&mut self) {
        let mesh = self.mesh.clone();
        let shared = self.shared.clone();
        self.pool_task = Some(tokio::spawn(async move {
            loop {
                let now = Instant::now();
                // The operator's view: one record for the whole site.
                let pools = shared.pools.values();
                let load = pools.clone().map(|p| p.load(now)).fold(0.0, f32::max);
                let mut warm: Vec<String> = pools.flat_map(|p| p.warm(now)).collect();
                warm.sort();
                warm.dedup();
                let record = IslandRecord {
                    id: mesh.node_id(),
                    units: UnitSet::new((0..shared.spec.slots as u32).collect()),
                    host: mesh.node_id(),
                    capabilities: warm,
                    load,
                    p50_latency_us: PREFILL.as_micros() as u32,
                };
                if let Err(error) = mesh.publish_island_topology(record).await {
                    eprintln!("{}: pool not published: {error}", shared.spec.name);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }));
    }

    /// Readiness answers this site has signed so far. Each goes once to every
    /// directly connected ingress that watches the model.
    pub fn readiness_signed(&self) -> u64 {
        self.mesh
            .node()
            .sensing_counters()
            .attestations_emitted
            .load(Ordering::Relaxed)
    }

    /// Signatures made for them: answers for the same ingresses share one.
    pub fn signatures(&self) -> u64 {
        self.mesh
            .node()
            .sensing_counters()
            .attestation_batches
            .load(Ordering::Relaxed)
    }

    pub fn spec(&self) -> &SiteSpec {
        &self.shared.spec
    }

    pub fn node_id(&self) -> u64 {
        self.mesh.node_id()
    }

    /// The order an unsensed call considers providers in.
    pub fn entity_bytes(&self) -> [u8; 32] {
        *self.mesh.node().entity_id().as_bytes()
    }

    /// The pool its first model runs in.
    pub fn scheduler(&self) -> &Scheduler {
        &self.shared.pools[self.shared.spec.models[0].name]
    }

    /// Take capacity out from under the mesh, as local work on the cluster
    /// would, and announce the change.
    pub fn occupy(&self, model: &'static str, tokens: u32) -> Option<Ticket> {
        let ticket = self.shared.pools[model].admit(model, tokens, Instant::now());
        self.shared.pool_changed(model);
        ticket
    }

    /// [`Scheduler::evict`], announced.
    pub fn evict(&self, model: &'static str, load: Duration) {
        self.shared.pools[model].evict(model, load);
        self.shared.pool_changed(model);
    }

    pub fn usage(&self) -> Vec<UsageRecord> {
        self.shared.usage.lock().clone()
    }

    pub fn served(&self) -> u64 {
        *self.shared.served.lock()
    }

    pub fn refused(&self) -> u64 {
        *self.shared.refused.lock()
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        if let Some(task) = self.pool_task.take() {
            task.abort();
        }
    }
}

/// Counts a request as being served for as long as it lives.
struct Active(Arc<SiteShared>, &'static str);

impl Active {
    fn new(site: Arc<SiteShared>, model: &'static str) -> Self {
        *site.active.lock().entry(model).or_default() += 1;
        Self(site, model)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        *self.0.active.lock().entry(self.1).or_default() -= 1;
    }
}

/// Serve one request: admit, wait for the slot, stream, record usage.
async fn infer(
    site: Arc<SiteShared>,
    model: &'static str,
    caller: OrgCaller,
    request: InferRequest,
    patience: Option<Duration>,
    sink: net_sdk::mesh_rpc::ResponseSinkTyped<InferEvent>,
) -> Result<(), String> {
    let name = site.spec.name.to_string();
    let arrived = Instant::now();
    let admit = || site.pools[model].admit_request(model, &request, arrived);
    let ticket = match site.admit(model, patience, admit) {
        Ok(ticket) => ticket,
        Err(refusal) => return sink.send_wait(&refusal).await,
    };
    site.pool_changed(model);
    // The slot is reserved until `finish` even if the caller hangs up, so the
    // edge for its release must not depend on this handler surviving.
    let release = site.clone();
    tokio::spawn(async move {
        tokio::time::sleep_until(ticket.start.into()).await;
        release.pool_changed(model);
        tokio::time::sleep_until(ticket.finish.into()).await;
        release.pool_changed(model);
    });

    let chunk =
        Duration::from_secs_f64(f64::from(TOKENS_PER_CHUNK) / f64::from(site.spec.tokens_per_sec));
    let _active = Active::new(site.clone(), model);
    let mut at = ticket.first_token;
    let mut left = request.tokens_out;
    while left > 0 {
        tokio::time::sleep_until(at.into()).await;
        let count = left.min(TOKENS_PER_CHUNK);
        sink.send_wait(&InferEvent::Tokens { count }).await?;
        left -= count;
        at += chunk;
    }
    site.record(model, &caller, request.tokens_in, request.tokens_out);
    let waited = ticket.start.saturating_duration_since(arrived);
    sink.send_wait(&InferEvent::Done {
        site: name,
        tokens_out: request.tokens_out,
        cached: ticket.cached,
        waited_ms: waited.as_millis() as u32,
    })
    .await
}

/// Announces a change when it goes out of scope, however that comes about.
struct ChangedOnDrop(Arc<SiteShared>);

impl Drop for ChangedOnDrop {
    fn drop(&mut self) {
        self.0.changed();
    }
}

/// Serve one request on a real [`Backend`].
async fn relay(
    site: Arc<SiteShared>,
    backend: Arc<dyn Backend>,
    model: &'static str,
    caller: OrgCaller,
    request: InferRequest,
    patience: Option<Duration>,
    sink: net_sdk::mesh_rpc::ResponseSinkTyped<InferEvent>,
) -> Result<(), String> {
    let name = site.spec.name.to_string();
    // Before `pieces`, so it is dropped after: the slot is free by then.
    let _changed = ChangedOnDrop(site.clone());
    let _active = Active::new(site.clone(), model);
    let mut pieces = match site.admit(model, patience, || backend.run(model, &request)) {
        Ok(pieces) => pieces,
        Err(refusal) => return sink.send_wait(&refusal).await,
    };
    site.changed();
    while let Some(piece) = pieces.next().await {
        let last = match piece {
            Piece::Chunk(data) => {
                let mut rest = data.as_str();
                while !rest.is_empty() {
                    let (piece, left) = rest.split_at(rest.floor_char_boundary(PIECE_BYTES));
                    rest = left;
                    let chunk = InferEvent::Chunk {
                        site: name.clone(),
                        data: piece.into(),
                        more: !rest.is_empty(),
                    };
                    sink.send_wait(&chunk).await?;
                }
                continue;
            }
            Piece::End {
                tokens_in,
                tokens_out,
                cached,
            } => {
                site.record(model, &caller, tokens_in, tokens_out);
                InferEvent::Done {
                    site: name,
                    tokens_out,
                    cached,
                    // The server does not say.
                    waited_ms: 0,
                }
            }
            Piece::Rejected { status, body } => InferEvent::Rejected { status, body },
            Piece::Unavailable => {
                *site.refused.lock() += 1;
                InferEvent::Busy { site: name }
            }
        };
        return sink.send_wait(&last).await;
    }
    Err("the server stopped before the answer was complete".into())
}

// ---------------------------------------------------------------------------
// Ingress
// ---------------------------------------------------------------------------

/// How one request ended.
#[derive(Debug, Clone)]
pub struct Outcome {
    /// `None` when every attempt found a full site.
    pub site: Option<String>,
    /// From the request's arrival to its first token, refusals included.
    pub first_token: Option<Duration>,
    pub busy: u32,
    /// What the site said of it: prompt tokens cached, and time queued.
    pub cached: u32,
    pub waited: Duration,
}

/// What a wait may exceed the expected one by, on top of a round trip, before
/// a request is placed again.
const PATIENCE: Duration = Duration::from_millis(50);

const INCOMPLETE: &str = "the stream ended before the answer was complete";

/// A call that has been opened at a site. Dropping it cancels the call there.
struct Placed {
    call: OrgDuplexCall<Upload, InferEvent>,
    /// What is left to send, the next item last.
    unsent: Vec<Upload>,
}

impl Placed {
    /// Open the call and send the first item.
    async fn open(
        client: OrgClient,
        service: &str,
        request: &InferRequest,
        patience: &HashMap<u64, Duration>,
    ) -> Result<Self, OrgSdkError> {
        let mut unsent = Upload::split(request);
        unsent.reverse();
        let mut call = client.call_duplex(service).await?;
        if let Some(mut first) = unsent.pop() {
            let patience = patience.get(&call.provider_node_id());
            first.patience_ms = patience.map(|patience| patience.as_millis() as u32);
            call.send(&first).await?;
        }
        Ok(Self { call, unsent })
    }

    /// The next event, after sending what is left of the request.
    async fn next(&mut self) -> Option<Result<InferEvent, OrgSdkError>> {
        while let Some(item) = self.unsent.pop() {
            if let Err(error) = self.call.send(&item).await {
                // A site that has already refused says why.
                let refusal = self.call.next().now_or_never().flatten();
                return Some(refusal.unwrap_or(Err(error)));
            }
        }
        let mut whole = String::new();
        loop {
            match self.call.next().await? {
                Ok(InferEvent::Chunk { site, data, more }) => {
                    whole.push_str(&data);
                    if !more {
                        let data = whole;
                        return Some(Ok(InferEvent::Chunk { site, data, more }));
                    }
                }
                event => return Some(event),
            }
        }
    }
}

/// An answer that has begun. Dropping it cancels the call at the site.
pub struct Answer {
    first: Option<InferEvent>,
    stream: Placed,
    busy: u32,
    done: bool,
}

/// How long opening a call may take before the request is placed again.
const OPEN_WITHIN: Duration = Duration::from_secs(2);

/// Whether another site may do better after this failure. Some are final for a
/// caller that names its provider; here the next attempt picks another. The
/// last two are a site that has just withdrawn the model.
fn may_place_again(error: &OrgSdkError) -> bool {
    match error {
        OrgSdkError::Rpc(error) => {
            default_retryable(error)
                || matches!(error, RpcError::NoRoute { .. })
                || matches!(error, RpcError::ServerError { status, .. }
                    if *status == RpcStatus::NotFound.to_wire())
        }
        OrgSdkError::AdmissionDenied(reason) => *reason == CoarseAdmissionReason::Unavailable,
        _ => false,
    }
}

/// The prompt speed an ingress reckons with, in tokens a second. It does not
/// know a site's own; an estimate is enough to tell a few hundred tokens from
/// ten thousand.
const ASSUMED_PROMPT_SPEED: f64 = 3_000.0;

/// The reading time from which a conversation stays with a site that is not
/// ready. Found with `model/model.py`; anything up to two seconds is close.
const WORTH_INSISTING: Duration = Duration::from_millis(500);

/// Where a conversation last ran, and how much of it is cached there. The
/// site may have evicted it since, and does not say so.
#[derive(Clone, Copy)]
struct Home {
    site: u64,
    tokens: u32,
}

impl Answer {
    /// The status and body of a request that a real server found wrong. Known
    /// before the first [`Self::next`].
    pub fn rejected(&self) -> Option<(u16, &str)> {
        match &self.first {
            Some(InferEvent::Rejected { status, body }) => Some((*status, body)),
            _ => None,
        }
    }

    /// The next item. `None` only after `Done`: a stream that stops early is
    /// an error, never a short answer.
    pub async fn next(&mut self) -> Option<Result<InferEvent, Error>> {
        if self.done {
            return None;
        }
        let event = match self.first.take() {
            Some(first) => Ok(first),
            None => match self.stream.next().await {
                Some(event) => event.map_err(Error::from),
                None => Err(INCOMPLETE.into()),
            },
        };
        self.done = !matches!(
            event,
            Ok(InferEvent::Tokens { .. } | InferEvent::Chunk { .. })
        );
        Some(event)
    }
}

/// The price of a partner's site when none is set: more than any wait, so ours
/// come first as they do without charging.
const LAST_RESORT: Duration = Duration::from_secs(3_600);

/// The region of an ingress that belongs to the partner organization. It holds
/// no grants, so only the partner's sites will serve it.
pub const PARTNER: &str = "partner";

pub struct Ingress {
    mesh: Mesh,
    /// Its organization is the partner's.
    partner: bool,
    region: String,
    /// The sites it has a session with.
    sites: Mutex<Vec<u64>>,
    client: OrgClient,
    sensing: bool,
    /// Open for the whole run, so readiness is already flowing when the first
    /// request arrives.
    watches: Mutex<Vec<SensingWatch>>,
    /// Grows with every conversation. A real ingress drops the old ones.
    homes: Mutex<HashMap<u64, Home>>,
    /// Whether a conversation prefers the site it last ran on.
    pub prefers_home: AtomicBool,
    /// Whether it stays there when that site is too busy to be ready, unless
    /// another is idle.
    pub insists: AtomicBool,
    /// Whether a site may turn a request away because its wait is longer than
    /// this ingress expected.
    pub checks: AtomicBool,
    /// Requests turned away so.
    pub moved_on: AtomicU64,
    /// Whether a new conversation goes to the idle site that would have read
    /// its prompt first, the trip there included.
    pub places_by_reading: AtomicBool,
    /// What using a partner's site is worth in time. `None`: our own ready
    /// sites always come first, however long they queue.
    pub partner_charge: Mutex<Option<Duration>>,
    /// Keeps every site ready to answer this ingress.
    prepares: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Ingress {
    fn drop(&mut self) {
        if let Some(task) = &self.prepares {
            task.abort();
        }
    }
}

/// Where an ingress finds a site.
#[derive(Clone)]
pub struct SiteAddress {
    pub node_id: u64,
    pub public_key: [u8; 32],
    pub address: std::net::SocketAddr,
}

impl Ingress {
    /// An ingress on its own machine. Returns at once: it keeps dialing every
    /// one of `sites`, and uses each as soon as it answers.
    pub async fn join(
        pass: &Pass,
        dir: &Path,
        sites: &[SiteAddress],
        models: &[String],
    ) -> Result<Self, Error> {
        let mesh = pass.enter(dir, "0.0.0.0:0", true).await?;
        let client = mesh.org(pass.credentials(&HashMap::new())?)?;
        mesh.start()?;
        mesh.announce_capabilities(CapabilitySet::new()).await?;
        for site in sites {
            let address = site.address.to_string();
            mesh.keep_attached_via(site.node_id, &address, &site.public_key)?;
        }
        let ids = sites.iter().map(|site| site.node_id).collect();
        let mut ingress = Self::on(mesh, client, ids, true);
        for model in models {
            ingress.watch(model)?;
        }
        // The first request for a model at a site is then as fast as the next.
        let (client, models) = (ingress.client.clone(), models.to_vec());
        ingress.prepares = Some(tokio::spawn(async move {
            loop {
                for model in &models {
                    let _ = client.prepare(&service(model)).await;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }));
        Ok(ingress)
    }

    fn on(mesh: Mesh, client: OrgClient, sites: Vec<u64>, sensing: bool) -> Self {
        Self {
            mesh,
            partner: false,
            region: String::new(),
            sites: Mutex::new(sites),
            client,
            sensing,
            watches: Mutex::new(Vec::new()),
            homes: Mutex::new(HashMap::new()),
            prefers_home: AtomicBool::new(true),
            insists: AtomicBool::new(true),
            checks: AtomicBool::new(true),
            moved_on: AtomicU64::new(0),
            places_by_reading: AtomicBool::new(true),
            partner_charge: Mutex::new(None),
            prepares: None,
        }
    }

    /// The client for one call: the partner's price, and for a conversation
    /// the time each idle site would take to read its prompt. The `home` that
    /// has it cached is charged nothing.
    ///
    /// Busy sites are all charged the slowest reading time. So an idle site
    /// comes first, and when none is idle the reading speed decides nothing:
    /// the fast sites are needed for the conversations they already hold, and
    /// sending every long prompt there made all of them worse
    /// (`model/model.py`).
    ///
    /// A site that already `failed` this request is asked again only when no
    /// other is left. One that `told` it of a longer wait is charged for that.
    fn client(
        &self,
        model: &str,
        request: &InferRequest,
        home: Option<Home>,
        failed: &[u64],
        told: &HashMap<u64, Duration>,
    ) -> OrgClient {
        let price = *self.partner_charge.lock();
        let reads = if home.is_some() {
            &self.prefers_home
        } else {
            &self.places_by_reading
        };
        let mut reading = HashMap::new();
        if request.conversation.is_some() && reads.load(Ordering::Relaxed) {
            for site in self.sites.lock().iter() {
                if let Some(speed) = self.reading_speed(*site, model) {
                    let time = f64::from(request.tokens_in) / f64::from(speed);
                    let time = Duration::from_secs_f64(time);
                    reading.insert(*site, time);
                }
            }
        }
        let mut client = self.client.avoiding(failed);
        if let Some(home) = home {
            let saved = f64::from(home.tokens.min(request.tokens_in)) / ASSUMED_PROMPT_SPEED;
            let saved = Duration::from_secs_f64(saved);
            // Sites that announce no speed: worth waiting at home for as long
            // as reading it again would take at a middling one.
            let head_start = if reading.is_empty() {
                saved
            } else {
                Duration::ZERO
            };
            client = client.preferring(home.site, head_start);
            // A short chat is read again sooner than a full queue moves.
            if saved >= WORTH_INSISTING && self.insists.load(Ordering::Relaxed) {
                client = client.insisting();
            }
        }
        if price.is_none() && reading.is_empty() && told.is_empty() {
            return client;
        }
        let ours = client.acting_org();
        let price = price.unwrap_or(LAST_RESORT);
        let slowest = reading.values().max().copied().unwrap_or_default();
        let told = told.clone();
        client.charging(move |site| {
            let expected = site.estimated_start.unwrap_or_default();
            let more = told.get(&site.node_id).copied().unwrap_or_default();
            let more = more.saturating_sub(expected);
            let price = if site.organization == ours {
                Duration::ZERO
            } else {
                price
            };
            let price = price + more;
            if home.is_some_and(|home| home.site == site.node_id) {
                return price;
            }
            let idle = site.estimated_start == Some(Duration::ZERO) && more.is_zero();
            let read = reading.get(&site.node_id).filter(|_| idle);
            price + read.copied().unwrap_or(slowest)
        })
    }

    pub fn node(&self) -> &Mesh {
        &self.mesh
    }

    /// One call, one provider, no selection here.
    pub async fn call(
        &self,
        model: &str,
        request: &InferRequest,
    ) -> Result<Vec<InferEvent>, Error> {
        let client = self.client(model, request, None, &[], &HashMap::new());
        let mut stream = Placed::open(client, &service(model), request, &HashMap::new()).await?;
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event?);
        }
        Ok(events)
    }

    /// Place a request and return once an answer has begun. Until then it may
    /// be placed again, up to `attempts` times in all: after `Busy`, and after
    /// a site that stopped or answers nothing. That one may have done part of the
    /// work, which costs GPU time and changes no answer. Once an answer has
    /// begun it never is. `Err(busy)` in the inner result: no attempt found a
    /// free site, and at least one found a full one.
    pub async fn open(
        &self,
        model: &str,
        request: &InferRequest,
        attempts: u32,
        backoff: Duration,
    ) -> Result<Result<Answer, u32>, Error> {
        let mut busy = 0;
        let mut failed = Vec::new();
        let mut told = HashMap::new();
        let mut home = request
            .conversation
            .filter(|_| self.prefers_home.load(Ordering::Relaxed))
            .and_then(|conversation| self.homes.lock().get(&conversation).copied());
        let service = service(model);
        for attempt in 1..=attempts {
            let client = self.client(model, request, home, &failed, &told);
            // The last attempt takes whatever wait it finds.
            let checks = attempt < attempts && self.checks.load(Ordering::Relaxed);
            let patience = if checks {
                self.patience(model, &told)
            } else {
                HashMap::new()
            };
            let opening = Placed::open(client, &service, request, &patience);
            // Opening takes one or two round trips. A site that needs longer
            // is silent by now, so the next attempt goes elsewhere.
            let opened = if attempt < attempts {
                match tokio::time::timeout(OPEN_WITHIN, opening).await {
                    Ok(opened) => opened,
                    Err(_) => continue,
                }
            } else {
                opening.await
            };
            let mut stream = match opened {
                Ok(stream) => stream,
                Err(error) if attempt < attempts && may_place_again(&error) => {
                    tokio::time::sleep(backoff).await;
                    continue;
                }
                // The sites that answered are full, and only a dead one is left.
                Err(error) if busy > 0 && may_place_again(&error) => break,
                Err(error) => return Err(error.into()),
            };
            let site = stream.call.provider_node_id();
            let event = tokio::select! {
                event = stream.next() => event,
                () = self.gone(site, model), if attempt < attempts => {
                    failed.push(site);
                    home = home.filter(|home| home.site != site);
                    continue;
                }
            };
            match event {
                Some(Ok(InferEvent::Later { wait_ms, .. })) => {
                    self.moved_on.fetch_add(1, Ordering::Relaxed);
                    told.insert(site, Duration::from_millis(wait_ms.into()));
                }
                Some(Ok(InferEvent::Busy { .. })) => {
                    busy += 1;
                    tokio::time::sleep(backoff).await;
                }
                Some(Ok(first)) => {
                    let refused = matches!(first, InferEvent::Rejected { .. });
                    if let Some(conversation) = request.conversation.filter(|_| !refused) {
                        let home = Home {
                            site,
                            tokens: request.tokens_in + request.tokens_out,
                        };
                        self.homes.lock().insert(conversation, home);
                    }
                    return Ok(Ok(Answer {
                        first: Some(first),
                        stream,
                        busy,
                        done: false,
                    }));
                }
                Some(Err(error)) if attempt < attempts && may_place_again(&error) => {
                    failed.push(site);
                    home = home.filter(|home| home.site != site);
                }
                Some(Err(error)) if busy > 0 && may_place_again(&error) => break,
                Some(Err(error)) => return Err(error.into()),
                None => return Err(INCOMPLETE.into()),
            }
        }
        Ok(Err(busy))
    }

    /// Have `site` answer, however long that takes: no choice, no other site,
    /// and waiting in line while it is full. For checking a site, and to
    /// compare routing with.
    pub async fn open_at(
        &self,
        site: u64,
        model: &str,
        request: &InferRequest,
    ) -> Result<Answer, Error> {
        let others: Vec<u64> = self.sites.lock().clone();
        let others: Vec<u64> = others.into_iter().filter(|id| *id != site).collect();
        let client = self.client.avoiding(&others);
        let (service, patience) = (service(model), HashMap::new());
        let mut busy = 0;
        loop {
            let opening = Placed::open(client.clone(), &service, request, &patience);
            let mut stream = tokio::time::timeout(OPEN_WITHIN, opening)
                .await
                .map_err(|_| "it did not answer the call")??;
            if stream.call.provider_node_id() != site {
                return Err("it cannot be called; another site would have answered".into());
            }
            match stream.next().await {
                Some(Ok(InferEvent::Busy { .. })) => {
                    busy += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Some(first) => {
                    return Ok(Answer {
                        first: Some(first?),
                        stream,
                        busy,
                        done: false,
                    })
                }
                None => return Err(INCOMPLETE.into()),
            }
        }
    }

    /// How long a request placed now may wait at each site: what was last
    /// heard, and the time that asking somewhere else instead would take.
    /// Taken before the choice, or an update between the two would have the
    /// request accept a wait it was not placed for.
    fn patience(&self, model: &str, told: &HashMap<u64, Duration>) -> HashMap<u64, Duration> {
        let wanted = capability(model);
        let mut watches = self.watches.lock();
        let watch = watches.iter_mut().find(|w| w.capability() == wanted);
        let Some(Ok(snapshot)) = watch.map(|w| w.snapshot()) else {
            return HashMap::new();
        };
        let patience = |site: &SensedProvider| {
            let expected = site.estimated_start()?;
            let told = told.get(&site.node_id()).copied().unwrap_or_default();
            let trip = self.mesh.node().direct_round_trip(site.node_id())?;
            Some((site.node_id(), expected.max(told) + trip + PATIENCE))
        };
        snapshot.providers().iter().filter_map(patience).collect()
    }

    /// Resolves once `site` answers nothing and another site could take its
    /// place. Never otherwise: a queue position is worth keeping through an
    /// outage that everyone shares.
    async fn gone(&self, site: u64, model: &str) {
        let node = self.mesh.node();
        let other = |id: &u64| *id != site && !node.peer_is_silent(*id) && self.offers(*id, model);
        while !(node.peer_is_silent(site) && self.sites.lock().iter().any(other)) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Serve one user request to the end.
    pub async fn infer(
        &self,
        model: &str,
        request: &InferRequest,
        attempts: u32,
        backoff: Duration,
    ) -> Result<Outcome, Error> {
        let arrived = Instant::now();
        let mut answer = match self.open(model, request, attempts, backoff).await? {
            Ok(answer) => answer,
            Err(busy) => {
                return Ok(Outcome {
                    site: None,
                    first_token: None,
                    busy,
                    cached: 0,
                    waited: Duration::ZERO,
                })
            }
        };
        let first_token = Some(arrived.elapsed());
        let mut outcome = Outcome {
            site: None,
            first_token,
            busy: 0,
            cached: 0,
            waited: Duration::ZERO,
        };
        while let Some(event) = answer.next().await {
            if let InferEvent::Done {
                site,
                cached,
                waited_ms,
                ..
            } = event?
            {
                outcome.site = Some(site);
                outcome.cached = cached;
                outcome.waited = Duration::from_millis(waited_ms.into());
            }
        }
        outcome.busy = answer.busy;
        Ok(outcome)
    }

    /// The models `site` announces.
    pub fn models_of(&self, site: u64) -> Vec<String> {
        let Some(announced) = self.mesh.capabilities_of(site) else {
            return Vec::new();
        };
        let views = announced.capabilities.views();
        let models = views.models().iter();
        models.map(|m| m.model_id.clone()).collect()
    }

    /// Whether `site` announces `model`.
    fn offers(&self, site: u64, model: &str) -> bool {
        self.models_of(site).iter().any(|m| m == model)
    }

    /// The prompt tokens a second a site announces for `model`.
    pub fn reading_speed(&self, site: u64, model: &str) -> Option<u32> {
        let announced = self.mesh.capabilities_of(site)?;
        let wanted = reads_tag(model);
        let tags = announced.capabilities.tags.iter();
        let speed = tags
            .filter_map(|tag| tag.to_string().strip_prefix(&wanted)?.parse().ok())
            .next()?;
        (speed > 0).then_some(speed)
    }

    /// The sites `model`'s next sensed call would prefer, best first.
    /// Empty without sensing.
    pub fn ranked(&self, model: &str) -> Result<Vec<u64>, Error> {
        let wanted = capability(model);
        for watch in self.watches.lock().iter_mut() {
            if watch.capability() == wanted {
                return Ok(watch.snapshot()?.ranked().to_vec());
            }
        }
        Ok(Vec::new())
    }

    /// Keep readiness for `model` flowing, from every site that offers it.
    pub fn watch(&self, model: &str) -> Result<(), Error> {
        let wanted = capability(model);
        let mut watches = self.watches.lock();
        if !watches.iter().any(|w| w.capability() == wanted) {
            let query = SensingQuery::new(wanted);
            watches.push(self.mesh.sensing()?.watch(query)?);
        }
        Ok(())
    }

    /// Get ready for the first request for `model` at every site, and say how
    /// many are.
    pub async fn prepare(&self, model: &str) -> Result<usize, Error> {
        Ok(self.client.prepare(&service(model)).await?)
    }

    /// How many sites it has a readiness verdict from for `model`.
    pub fn seen(&self, model: &str) -> usize {
        self.seen_at(model, &self.sites.lock())
    }

    /// How long until `site` starts a request for `model`, as it last said.
    pub fn estimated_start(&self, site: u64, model: &str) -> Option<Duration> {
        let wanted = capability(model);
        let mut watches = self.watches.lock();
        let watch = watches.iter_mut().find(|w| w.capability() == wanted)?;
        watch.snapshot().ok()?.provider(site)?.estimated_start()
    }

    /// Whether it has a readiness verdict from `site` for `model`.
    pub fn sees(&self, site: u64, model: &str) -> bool {
        self.seen_at(model, &[site]) == 1
    }

    fn seen_at(&self, model: &str, sites: &[u64]) -> usize {
        let wanted = capability(model);
        let mut watches = self.watches.lock();
        let watch = watches.iter_mut().find(|w| w.capability() == wanted);
        let Some(Ok(snapshot)) = watch.map(|w| w.snapshot()) else {
            return 0;
        };
        let known = |id: &&u64| {
            let row = snapshot.provider(**id);
            row.is_some_and(|row| row.viability() != SensedViability::Potential)
        };
        sites.iter().filter(known).count()
    }

    /// How many sites offer `model` without this ingress being able to watch
    /// their load, because it is at the limit of what a node may watch.
    pub fn unwatched(&self, model: &str) -> usize {
        let wanted = capability(model);
        let mut watches = self.watches.lock();
        let watch = watches.iter_mut().find(|w| w.capability() == wanted);
        let Some(Ok(snapshot)) = watch.map(|w| w.snapshot()) else {
            return 0;
        };
        let providers = snapshot.providers().iter();
        providers.filter(|row| !row.is_watched()).count()
    }

    /// Whether this ingress sees and can call every one of `sites` for
    /// `model`, and has a readiness verdict from each when it senses.
    fn settled(&self, model: &str, sites: &[u64]) -> Result<bool, Error> {
        let node = self.mesh.node();
        let authority = CapabilityAuthorityId::for_tag(&capability(model));
        let granted = self
            .client
            .grants()
            .iter()
            .filter(|grant| grant.capability == authority)
            .flat_map(|grant| node.granted_capability_providers(&grant.grant_id));
        let discovered: Vec<u64> = node
            .owner_private_capability_providers(&authority)
            .into_iter()
            .chain(granted)
            .map(|row| row.provider.node_id())
            .collect();
        let callable = sites
            .iter()
            .all(|id| discovered.contains(id) && node.peer_entity_id(*id).is_some());
        // The operator's view: the site's public facts, not needed to call it.
        let public = self
            .mesh
            .find_nodes(&CapabilityFilter::new().require_tag(format!("model:{model}")));
        if !callable || !sites.iter().all(|id| public.contains(id)) {
            return Ok(false);
        }
        if !self.sensing {
            return Ok(true);
        }
        if !sites.iter().all(|id| node.direct_round_trip(*id).is_some()) {
            return Ok(false);
        }
        self.watch(model)?;
        let wanted = capability(model);
        let mut watches = self.watches.lock();
        let Some(watch) = watches.iter_mut().find(|w| w.capability() == wanted) else {
            return Ok(false);
        };
        let snapshot = watch.snapshot()?;
        // A watch covers our own organization. A partner's site is sensed by
        // the call itself, which starts with the first one.
        let ours: Vec<u64> = node
            .owner_private_capability_providers(&authority)
            .into_iter()
            .map(|row| row.provider.node_id())
            .collect();
        Ok(sites.iter().filter(|id| ours.contains(id)).all(|id| {
            snapshot
                .provider(*id)
                .is_some_and(|row| row.viability() != SensedViability::Potential)
        }))
    }
}

// ---------------------------------------------------------------------------
// Federation
// ---------------------------------------------------------------------------

pub struct Federation {
    pub sites: Vec<Site>,
    pub ingresses: Vec<Ingress>,
    links: Mutex<Vec<SlowLink>>,
    apart: Duration,
    /// What the partner shares with us.
    shared: HashMap<&'static str, Shared>,
    orgs: [Org; 2],
}

impl Federation {
    /// Stand up every site and `ingresses` callers, connect each caller to
    /// each site, and return once every call can be made.
    pub async fn stand_up(
        specs: Vec<SiteSpec>,
        ingresses: usize,
        sensing: bool,
    ) -> Result<Self, Error> {
        Self::stand_up_apart(specs, &vec![""; ingresses], Duration::ZERO, sensing).await
    }

    /// [`Self::stand_up`] with one ingress in each of `regions`, and a round
    /// trip of `apart` between an ingress and every site of another region.
    pub async fn stand_up_apart(
        specs: Vec<SiteSpec>,
        regions: &[&str],
        apart: Duration,
        sensing: bool,
    ) -> Result<Self, Error> {
        let sites = specs.into_iter().map(|spec| (spec, None)).collect();
        Self::stand_up_with(sites, regions, apart, sensing).await
    }

    /// [`Self::stand_up_apart`], with what runs each site's requests. `None`
    /// simulates it.
    pub async fn stand_up_with(
        specs: Vec<(SiteSpec, Option<Arc<dyn Backend>>)>,
        regions: &[&str],
        apart: Duration,
        sensing: bool,
    ) -> Result<Self, Error> {
        let federation = Self::assemble(specs, regions, apart, sensing).await?;
        federation.settle().await?;
        Ok(federation)
    }

    /// [`Self::stand_up_with`], without waiting until every call can be made.
    pub async fn assemble(
        specs: Vec<(SiteSpec, Option<Arc<dyn Backend>>)>,
        regions: &[&str],
        apart: Duration,
        sensing: bool,
    ) -> Result<Self, Error> {
        let mut org = Org::new()?;
        let mut partner = Org::new()?;
        // One mesh, so one network key, and each lists the other. That admits
        // a node to the network and says nothing about what it may call.
        partner.psk = org.psk;
        org.partners.push(partner.keypair.org_id());
        partner.partners.push(org.keypair.org_id());
        let mut shared = HashMap::new();
        for (spec, _) in specs.iter().filter(|(spec, _)| spec.partner) {
            for model in &spec.models {
                if !shared.contains_key(model.name) {
                    shared.insert(model.name, partner.share(model.name, &org)?);
                }
            }
        }
        let mut sites = Vec::new();
        for (spec, backend) in specs {
            let owner = if spec.partner { &partner } else { &org };
            let (mesh, _) = owner.member(spec.name, true).await?;
            sites.push(Site::on(mesh, spec, &shared, backend)?);
        }
        let mut callers = Vec::new();
        let mut links = Vec::new();
        for (index, region) in regions.iter().enumerate() {
            let is_partner = *region == PARTNER;
            let ungranted = HashMap::new();
            let (owner, granted) = if is_partner {
                (&partner, &ungranted)
            } else {
                (&org, &shared)
            };
            let (mesh, pass) = owner.member(&format!("ingress-{index}"), sensing).await?;
            // Protected calls need a direct session to the provider.
            for site in &sites {
                let mut address = site.mesh.local_addr();
                if !apart.is_zero() && site.spec().region != *region {
                    let link = SlowLink::open(site.node_id(), address, apart / 2).await?;
                    address = link.address;
                    links.push(link);
                }
                let address = address.to_string();
                let (accepted, connected) = tokio::join!(
                    site.mesh.accept(mesh.node_id()),
                    mesh.connect(&address, site.mesh.public_key(), site.node_id()),
                );
                accepted?;
                connected?;
                // Dial it again whenever it restarts or drops out.
                mesh.keep_attached(site.node_id());
            }
            let client = mesh.org(pass.credentials(granted)?)?;
            let ids = sites.iter().map(Site::node_id).collect();
            let mut ingress = Ingress::on(mesh, client, ids, sensing);
            ingress.partner = is_partner;
            ingress.region = (*region).into();
            callers.push(ingress);
        }
        for site in &mut sites {
            site.start().await?;
        }
        for ingress in &callers {
            ingress.mesh.start()?;
            ingress
                .mesh
                .announce_capabilities(CapabilitySet::new())
                .await?;
        }
        Ok(Self {
            sites,
            ingresses: callers,
            links: Mutex::new(links),
            apart,
            shared,
            orgs: [org, partner],
        })
    }

    /// Bring a site up while everything else runs. A new name joins: every
    /// ingress dials it. A name seen before is that site after a restart, at
    /// its old address, and the ingresses are left to notice.
    pub async fn bring_up(&self, spec: SiteSpec) -> Result<Site, Error> {
        let org = &self.orgs[usize::from(spec.partner)];
        let returns = org.members.lock().contains_key(spec.name);
        let region = spec.region;
        let (mesh, _) = org.member(spec.name, true).await?;
        let mut site = Site::on(mesh, spec, &self.shared, None)?;
        let (id, address) = (site.node_id(), site.mesh.local_addr());
        if returns {
            let mut ends = Vec::new();
            for link in self.links.lock().iter().filter(|link| link.site == id) {
                ends.push((link.far.clone(), link.cut.clone()));
            }
            for (far, cut) in ends {
                far.connect(address).await?;
                cut.store(false, Ordering::Relaxed);
            }
            site.start().await?;
            return Ok(site);
        }
        site.start().await?;
        for ingress in &self.ingresses {
            let mut address = address;
            if !self.apart.is_zero() && ingress.region != region {
                let link = SlowLink::open(id, address, self.apart / 2).await?;
                address = link.address;
                self.links.lock().push(link);
            }
            let address = address.to_string();
            let key = site.mesh.public_key();
            ingress.mesh.connect_via(&address, key, id).await?;
            ingress.mesh.keep_attached(id);
            ingress.sites.lock().push(id);
        }
        Ok(site)
    }

    /// Have `site` offer a model of its spec that it withdrew.
    pub async fn offer(&self, site: &Site, model: &'static str) -> Result<(), Error> {
        let spec = site.spec().models.iter().find(|m| m.name == model);
        let spec = spec.ok_or("the site has no such model")?;
        site.shared.pools[model].offer(spec, Instant::now());
        site.serve(model, &self.shared)?;
        let public = site.public_capabilities();
        site.mesh.announce_capabilities(public).await?;
        Ok(())
    }

    /// Lose this many datagrams in ten thousand on every delayed link.
    pub fn lose(&self, per_ten_thousand: u64) {
        for link in self.links.lock().iter() {
            link.loss.store(per_ten_thousand, Ordering::Relaxed);
        }
    }

    /// Cut (or restore) every delayed link to `site`. Only links that
    /// [`Self::stand_up_apart`] put a delay on can be cut.
    pub fn cut(&self, site: u64, cut: bool) {
        for link in self.links.lock().iter().filter(|link| link.site == site) {
            link.cut.store(cut, Ordering::Relaxed);
        }
    }

    async fn settle(&self) -> Result<(), Error> {
        let deadline = Instant::now() + SETTLE;
        for ingress in &self.ingresses {
            let mut offers: HashMap<&'static str, Vec<u64>> = HashMap::new();
            for site in &self.sites {
                if ingress.partner && !site.spec().partner {
                    continue;
                }
                for model in &site.spec().models {
                    offers.entry(model.name).or_default().push(site.node_id());
                }
            }
            for (model, sites) in &offers {
                while !ingress.settled(model, sites)? {
                    if Instant::now() > deadline {
                        return Err(format!("{model} was not callable at every site").into());
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        }
        Ok(())
    }
}
