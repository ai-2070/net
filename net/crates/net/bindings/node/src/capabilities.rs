// `#[napi]` exports to JS leave items "unused" from Rust's POV, so
// clippy's dead-code analysis doesn't apply to this module. Suppress
// at file scope.
#![allow(dead_code)]

//! NAPI surface for capability declarations — the POJO shapes the TS
//! SDK passes through to the mesh, plus the conversions between them
//! and the core `CapabilitySet` / `CapabilityFilter` types.
//!
//! Design: the POJOs are a flattened, JS-friendly projection of the
//! core types. Unset fields (`None` / empty) convert to the core
//! default, so TS callers can write
//! `{ tags: ['gpu'] }` without touching hardware / software / limits.

use napi::bindgen_prelude::*;
use napi_derive::napi;

use net::adapter::net::behavior::capability::{
    AcceleratorInfo, AcceleratorType, CapabilityFilter, CapabilityRequirement, CapabilitySet,
    GpuInfo, GpuVendor, HardwareCapabilities, Modality, ModelCapability, ResourceLimits,
    SoftwareCapabilities, ToolCapability,
};
use net::adapter::net::behavior::Tag;

// =========================================================================
// Capability parts, slice 6: snapshots with `complete`, typed refusal
// =========================================================================

/// One peer's capability set as this node has discovered it, with its
/// `complete` flag (`capabilitiesOf` / `findCapabilities`). `tags` are
/// wire-format strings, sorted — the `(tags, metadata)` context the TS
/// SDK's `evaluatePredicatePartial` takes, with `complete` as its flag.
#[napi(object)]
pub struct CapabilitySnapshotJs {
    pub node_id: BigInt,
    pub tags: Vec<String>,
    pub metadata: std::collections::HashMap<String, String>,
    /// `false` only for a peer announcing as capability parts whose
    /// current era has not fully arrived.
    pub complete: bool,
}

pub(crate) fn capability_snapshot_to_js(
    snapshot: net::adapter::net::behavior::fold::capability_bridge::CapabilitySnapshot,
) -> CapabilitySnapshotJs {
    CapabilitySnapshotJs {
        node_id: BigInt::from(snapshot.node_id),
        tags: snapshot.tag_strings(),
        metadata: snapshot.capabilities.metadata.into_iter().collect(),
        complete: snapshot.complete,
    }
}

/// The JS error an announce failure throws. A refused set is the core's
/// typed refusal, surfaced as its `announce_refused:<kind>: <message>`
/// wire string (the Rust-owned classification; the TS SDK recovers
/// `kind` from it) — never matched here by variant. Anything else keeps
/// the `capability: ` prefix.
pub(crate) fn announce_error(e: net::error::AdapterError) -> Error {
    match e.announce_refusal() {
        Some(refusal) => Error::from_reason(refusal.to_wire()),
        None => Error::from_reason(format!("capability: {e}")),
    }
}

/// Rust's classification of an announce-refusal error message: its kind
/// (`"too_many_tags"`, `"over_one_packet"`, …), or `null` when `wire` is
/// not an announce-refusal string this build knows. The shared fixture is
/// `tests/cross_lang_capability/announce_refusal_vectors.json`.
#[napi]
pub fn announce_refusal_kind(wire: String) -> Option<String> {
    net::error::classify_announce_refused_wire(&wire).map(str::to_owned)
}

// =========================================================================
// POJO types
// =========================================================================

#[napi(object)]
pub struct CapabilitySetJs {
    pub hardware: Option<HardwareJs>,
    pub software: Option<SoftwareJs>,
    pub models: Option<Vec<ModelJs>>,
    pub tools: Option<Vec<ToolJs>>,
    pub tags: Option<Vec<String>>,
    pub limits: Option<CapabilityLimitsJs>,
}

#[napi(object)]
pub struct HardwareJs {
    pub cpu_cores: Option<u32>,
    pub cpu_threads: Option<u32>,
    pub memory_gb: Option<u32>,
    pub gpu: Option<GpuInfoJs>,
    pub additional_gpus: Option<Vec<GpuInfoJs>>,
    pub storage_gb: Option<BigInt>,
    pub network_gbps: Option<u32>,
    pub accelerators: Option<Vec<AcceleratorJs>>,
}

#[napi(object)]
pub struct GpuInfoJs {
    /// Lowercase vendor name: `nvidia` | `amd` | `intel` | `apple` |
    /// `qualcomm` | `unknown`.
    pub vendor: Option<String>,
    pub model: String,
    pub vram_gb: u32,
    pub compute_units: Option<u32>,
    pub tensor_cores: Option<u32>,
    pub fp16_tflops_x10: Option<u32>,
}

#[napi(object)]
pub struct AcceleratorJs {
    /// `tpu` | `npu` | `fpga` | `asic` | `dsp` | `unknown`.
    pub kind: String,
    pub model: String,
    pub memory_gb: Option<u32>,
    /// TOPS × 10 (matches the core's integer storage).
    pub tops_x10: Option<u32>,
}

#[napi(object)]
pub struct SoftwareJs {
    pub os: Option<String>,
    pub os_version: Option<String>,
    /// `[ [runtime_name, version] ]` pairs.
    pub runtimes: Option<Vec<Vec<String>>>,
    pub frameworks: Option<Vec<Vec<String>>>,
    pub cuda_version: Option<String>,
    pub drivers: Option<Vec<Vec<String>>>,
}

#[napi(object)]
pub struct ModelJs {
    pub model_id: String,
    pub family: Option<String>,
    /// Parameter count, billions × 10 (70 B ⇒ 700). Matches the
    /// core's integer encoding — no float precision loss.
    pub parameters_b_x10: Option<u32>,
    pub context_length: Option<u32>,
    pub quantization: Option<String>,
    /// Lowercase modality names: `text`, `image`, `audio`, `video`,
    /// `code`, `embedding`, `tool-use`.
    pub modalities: Option<Vec<String>>,
    pub tokens_per_sec: Option<u32>,
    pub loaded: Option<bool>,
}

#[napi(object)]
pub struct ToolJs {
    pub tool_id: String,
    pub name: Option<String>,
    pub version: Option<String>,
    pub input_schema: Option<String>,
    pub output_schema: Option<String>,
    pub requires: Option<Vec<String>>,
    pub estimated_time_ms: Option<u32>,
    pub stateless: Option<bool>,
}

#[napi(object)]
pub struct CapabilityLimitsJs {
    pub max_concurrent_requests: Option<u32>,
    pub max_tokens_per_request: Option<u32>,
    pub rate_limit_rpm: Option<u32>,
    pub max_batch_size: Option<u32>,
    pub max_input_bytes: Option<u32>,
    pub max_output_bytes: Option<u32>,
}

#[napi(object)]
pub struct CapabilityFilterJs {
    pub require_tags: Option<Vec<String>>,
    pub require_models: Option<Vec<String>>,
    pub require_tools: Option<Vec<String>>,
    pub min_memory_gb: Option<u32>,
    pub require_gpu: Option<bool>,
    /// Lowercase vendor name; see `GpuInfoJs::vendor`.
    pub gpu_vendor: Option<String>,
    pub min_vram_gb: Option<u32>,
    pub min_context_length: Option<u32>,
    pub require_modalities: Option<Vec<String>>,
}

/// A placement requirement: the base [`CapabilityFilterJs`] plus four
/// optional scoring weights.
///
/// Every candidate that passes the filter is scored; a higher weight
/// tips the choice toward more memory / more VRAM / faster inference /
/// a larger share of models already loaded. Weights are finite numbers
/// in `[0, 1]`; the core clamps anything outside that range, and
/// [`capability_requirement_from_js`] refuses `NaN` and the infinities
/// outright. An absent weight is `0.0` — the axis is not consulted.
///
/// With every weight at `0.0` (or absent) all candidates score equally
/// and selection falls back to the lowest matching node id.
#[napi(object)]
pub struct CapabilityRequirementJs {
    pub filter: CapabilityFilterJs,
    pub prefer_more_memory: Option<f64>,
    pub prefer_more_vram: Option<f64>,
    pub prefer_faster_inference: Option<f64>,
    pub prefer_loaded_models: Option<f64>,
}

// =========================================================================
// Conversions: JS POJO → core
// =========================================================================

fn parse_gpu_vendor(s: &str) -> GpuVendor {
    match s.to_ascii_lowercase().as_str() {
        "nvidia" => GpuVendor::Nvidia,
        "amd" => GpuVendor::Amd,
        "intel" => GpuVendor::Intel,
        "apple" => GpuVendor::Apple,
        "qualcomm" => GpuVendor::Qualcomm,
        _ => GpuVendor::Unknown,
    }
}

fn gpu_vendor_to_string(v: GpuVendor) -> String {
    match v {
        GpuVendor::Nvidia => "nvidia".into(),
        GpuVendor::Amd => "amd".into(),
        GpuVendor::Intel => "intel".into(),
        GpuVendor::Apple => "apple".into(),
        GpuVendor::Qualcomm => "qualcomm".into(),
        GpuVendor::Unknown => "unknown".into(),
    }
}

/// The modality vocabulary, for error messages. Kept beside the parser
/// so a new `Modality` variant cannot be added to one and not the other.
const MODALITY_NAMES: &str = "text, image, audio, video, code, embedding, tool-use";

/// Parse a modality name, rejecting anything outside the vocabulary.
///
/// Fallible on purpose. This used to fall through to `Modality::Text`,
/// which was wrong in two different directions depending on where the
/// value came from: on an *announcement* a typo advertised a Text
/// capability the node does not have, and on a *filter* it silently
/// selected Text nodes instead of the intended ones. Neither surfaced
/// an error. The C/Go path had the mirror-image bug — it dropped
/// unknown values, which on a filter removes the constraint and
/// broadens matching to every otherwise-eligible node.
fn parse_modality(s: &str) -> napi::Result<Modality> {
    match s.to_ascii_lowercase().as_str() {
        "text" => Ok(Modality::Text),
        "image" => Ok(Modality::Image),
        "audio" => Ok(Modality::Audio),
        "video" => Ok(Modality::Video),
        "code" => Ok(Modality::Code),
        "embedding" => Ok(Modality::Embedding),
        "tool-use" | "tool_use" | "tooluse" => Ok(Modality::ToolUse),
        other => Err(napi::Error::from_reason(format!(
            "Invalid modality: {other}. Use one of: {MODALITY_NAMES}"
        ))),
    }
}

fn parse_accelerator_type(s: &str) -> AcceleratorType {
    match s.to_ascii_lowercase().as_str() {
        "tpu" => AcceleratorType::Tpu,
        "npu" => AcceleratorType::Npu,
        "fpga" => AcceleratorType::Fpga,
        "asic" => AcceleratorType::Asic,
        "dsp" => AcceleratorType::Dsp,
        _ => AcceleratorType::Unknown,
    }
}

/// Convert an optional JS `BigInt` to `u64`, rejecting values that do
/// not survive the conversion.
///
/// This used to fall back to `0`, which is indistinguishable from a
/// genuine zero. `storageGb: -1n` and `storageGb: 2n ** 64n` both
/// announced "no storage" rather than failing, so a node advertised a
/// hardware profile its operator never described and the caller had no
/// way to tell. Every other boundary already refuses these: PyO3's
/// integer extraction rejects out-of-`u64`, Go's field is `uint64`,
/// and the C JSON deserializer rejects negative and overflowing input.
fn bigint_to_u64(field: &str, b: Option<BigInt>) -> napi::Result<Option<u64>> {
    let Some(v) = b else {
        return Ok(None);
    };
    let (signed, value, lossless) = v.get_u64();
    if signed {
        return Err(napi::Error::from_reason(format!(
            "{field} must not be negative"
        )));
    }
    if !lossless {
        return Err(napi::Error::from_reason(format!(
            "{field} exceeds the u64 range and would be truncated"
        )));
    }
    Ok(Some(value))
}

fn pair_vec(xs: Option<Vec<Vec<String>>>) -> Vec<(String, String)> {
    xs.unwrap_or_default()
        .into_iter()
        .filter_map(|mut p| {
            if p.len() >= 2 {
                Some((std::mem::take(&mut p[0]), std::mem::take(&mut p[1])))
            } else {
                None
            }
        })
        .collect()
}

/// Clamp an untrusted JS `u32` into a core `u16` field, saturating
/// at `u16::MAX`. Bare `as u16` silently wraps on overflow — a
/// misbehaving / malicious caller could report 65536 cores and have
/// it land as 0 on the wire. Mirrors the accelerator `tops_x10`
/// site and keeps every capability conversion consistent.
#[inline]
fn saturating_u16(v: u32) -> u16 {
    v.min(u16::MAX as u32) as u16
}

fn gpu_info_from_js(g: GpuInfoJs) -> GpuInfo {
    let vendor = g
        .vendor
        .as_deref()
        .map(parse_gpu_vendor)
        .unwrap_or(GpuVendor::Unknown);
    let mut info = GpuInfo::new(vendor, g.model, g.vram_gb);
    if let Some(cu) = g.compute_units {
        info = info.with_compute_units(saturating_u16(cu));
    }
    if let Some(tc) = g.tensor_cores {
        info = info.with_tensor_cores(saturating_u16(tc));
    }
    if let Some(tf) = g.fp16_tflops_x10 {
        // CR-25: write the integer field directly. The
        // `with_fp16_tflops(tf as f32 / 10.0)` round-trip used to
        // re-multiply by 10 inside the builder, and f32's 24-bit
        // mantissa loses precision for values > 16,777,216:
        // tf=20_000_005 round-tripped to 20_000_004 or
        // 20_000_008. Mirrors the model.parameters_b_x10 path
        // which also writes the field directly.
        info.fp16_tflops_x10 = tf;
    }
    info
}

fn gpu_info_to_js(g: &GpuInfo) -> GpuInfoJs {
    GpuInfoJs {
        vendor: Some(gpu_vendor_to_string(g.vendor)),
        model: g.model.clone(),
        vram_gb: g.vram_gb,
        compute_units: Some(g.compute_units as u32),
        tensor_cores: Some(g.tensor_cores as u32),
        fp16_tflops_x10: Some(g.fp16_tflops_x10),
    }
}

fn accelerator_from_js(a: AcceleratorJs) -> AcceleratorInfo {
    AcceleratorInfo {
        accel_type: parse_accelerator_type(&a.kind),
        model: a.model,
        memory_gb: a.memory_gb.unwrap_or(0),
        tops_x10: a.tops_x10.map(saturating_u16).unwrap_or(0),
    }
}

fn hardware_from_js(h: HardwareJs) -> napi::Result<HardwareCapabilities> {
    let mut hw = HardwareCapabilities::new();
    if let (Some(cores), Some(threads)) = (h.cpu_cores, h.cpu_threads) {
        hw = hw.with_cpu(saturating_u16(cores), saturating_u16(threads));
    } else if let Some(cores) = h.cpu_cores {
        let c = saturating_u16(cores);
        hw = hw.with_cpu(c, c);
    }
    if let Some(mb) = h.memory_gb {
        hw = hw.with_memory(mb);
    }
    if let Some(g) = h.gpu {
        hw = hw.with_gpu(gpu_info_from_js(g));
    }
    for g in h.additional_gpus.unwrap_or_default() {
        hw = hw.add_gpu(gpu_info_from_js(g));
    }
    if let Some(storage) = bigint_to_u64("storageGb", h.storage_gb)? {
        hw = hw.with_storage(storage);
    }
    if let Some(gbps) = h.network_gbps {
        hw = hw.with_network(gbps);
    }
    for a in h.accelerators.unwrap_or_default() {
        hw = hw.add_accelerator(accelerator_from_js(a));
    }
    Ok(hw)
}

fn software_from_js(s: SoftwareJs) -> SoftwareCapabilities {
    let mut sw = SoftwareCapabilities::new()
        .with_os(s.os.unwrap_or_default(), s.os_version.unwrap_or_default());
    for (k, v) in pair_vec(s.runtimes) {
        sw = sw.add_runtime(k, v);
    }
    for (k, v) in pair_vec(s.frameworks) {
        sw = sw.add_framework(k, v);
    }
    if let Some(c) = s.cuda_version {
        sw = sw.with_cuda(c);
    }
    sw.drivers = pair_vec(s.drivers);
    sw
}

fn model_from_js(m: ModelJs) -> napi::Result<ModelCapability> {
    let mut mc = ModelCapability::new(m.model_id, m.family.unwrap_or_default());
    if let Some(p) = m.parameters_b_x10 {
        // Field is public + stable — set directly to avoid the
        // builder's f32-roundtrip. Keeps billions-of-params precise.
        mc.parameters_b_x10 = p;
    }
    if let Some(c) = m.context_length {
        mc = mc.with_context_length(c);
    }
    if let Some(q) = m.quantization {
        mc = mc.with_quantization(q);
    }
    for mod_name in m.modalities.unwrap_or_default() {
        mc = mc.add_modality(parse_modality(&mod_name)?);
    }
    if let Some(t) = m.tokens_per_sec {
        mc = mc.with_tokens_per_sec(t);
    }
    if let Some(l) = m.loaded {
        mc = mc.with_loaded(l);
    }
    Ok(mc)
}

fn tool_from_js(t: ToolJs) -> ToolCapability {
    let mut tc = ToolCapability::new(t.tool_id, t.name.unwrap_or_default());
    if let Some(v) = t.version {
        tc = tc.with_version(v);
    }
    if let Some(s) = t.input_schema {
        tc = tc.with_input_schema(s);
    }
    if let Some(s) = t.output_schema {
        tc = tc.with_output_schema(s);
    }
    for r in t.requires.unwrap_or_default() {
        tc = tc.requires(r);
    }
    if let Some(ms) = t.estimated_time_ms {
        tc = tc.with_estimated_time(ms);
    }
    if let Some(st) = t.stateless {
        tc = tc.with_stateless(st);
    }
    tc
}

fn limits_from_js(l: CapabilityLimitsJs) -> ResourceLimits {
    let mut rl = ResourceLimits::new();
    if let Some(n) = l.max_concurrent_requests {
        rl = rl.with_max_concurrent(n);
    }
    if let Some(n) = l.max_tokens_per_request {
        rl = rl.with_max_tokens(n);
    }
    if let Some(n) = l.rate_limit_rpm {
        rl = rl.with_rate_limit(n);
    }
    if let Some(n) = l.max_batch_size {
        rl = rl.with_max_batch(n);
    }
    if let Some(n) = l.max_input_bytes {
        rl.max_input_bytes = n;
    }
    if let Some(n) = l.max_output_bytes {
        rl.max_output_bytes = n;
    }
    rl
}

pub fn capability_set_from_js(caps: CapabilitySetJs) -> napi::Result<CapabilitySet> {
    let mut cs = CapabilitySet::new();
    if let Some(h) = caps.hardware {
        cs = cs.with_hardware(hardware_from_js(h)?);
    }
    if let Some(s) = caps.software {
        cs = cs.with_software(software_from_js(s));
    }
    for m in caps.models.unwrap_or_default() {
        cs = cs.add_model(model_from_js(m)?);
    }
    for t in caps.tools.unwrap_or_default() {
        cs = cs.add_tool(tool_from_js(t));
    }
    // SDK consumers may supply reserved-prefix tags (`scope:*`,
    // `causal:*`, …). `CapabilitySet::add_tag` routes through
    // `Tag::parse_user`, which silently drops reserved prefixes —
    // correct for application-facing input, wrong at the binding
    // boundary where the JS caller is the SDK. Parse via the
    // unrestricted `Tag::parse` and insert directly.
    for tag in caps.tags.unwrap_or_default() {
        if let Ok(t) = Tag::parse(&tag) {
            cs.tags.insert(t);
        }
    }
    if let Some(l) = caps.limits {
        cs = cs.with_limits(limits_from_js(l));
    }
    Ok(cs)
}

pub fn capability_filter_from_js(f: CapabilityFilterJs) -> napi::Result<CapabilityFilter> {
    let mut cf = CapabilityFilter::new();
    for t in f.require_tags.unwrap_or_default() {
        cf = cf.require_tag(t);
    }
    for m in f.require_models.unwrap_or_default() {
        cf = cf.require_model(m);
    }
    for t in f.require_tools.unwrap_or_default() {
        cf = cf.require_tool(t);
    }
    if let Some(mb) = f.min_memory_gb {
        cf = cf.with_min_memory(mb);
    }
    if f.require_gpu.unwrap_or(false) {
        cf = cf.require_gpu();
    }
    if let Some(v) = f.gpu_vendor {
        cf = cf.with_gpu_vendor(parse_gpu_vendor(&v));
    }
    if let Some(mb) = f.min_vram_gb {
        cf = cf.with_min_vram(mb);
    }
    if let Some(n) = f.min_context_length {
        cf = cf.with_min_context(n);
    }
    for m in f.require_modalities.unwrap_or_default() {
        cf = cf.require_modality(parse_modality(&m)?);
    }
    Ok(cf)
}

/// Convert a JS placement requirement to the core
/// [`CapabilityRequirement`].
///
/// Rejects a non-finite weight instead of narrowing it. JS numbers are
/// f64 and carry `NaN` / `Infinity`, neither of which the core's
/// `clamp(0.0, 1.0)` maps to anything sensible: `NaN.clamp` returns
/// `NaN`, which poisons the candidate's score and makes it lose every
/// comparison, so a requirement that reads as "strongly prefer VRAM"
/// would silently select as if unweighted. `Infinity` clamps to `1.0`,
/// which is at least in range but is not what the caller wrote.
///
/// The C ABI never had this problem — it takes JSON, which cannot
/// spell either value. This is the boundary where a dynamic language
/// can, so it is the boundary that has to refuse.
///
/// Finite out-of-range values are NOT rejected: they pass to the core
/// builders and clamp there, keeping one clamp contract across Rust,
/// Go, C, Node and Python.
pub fn capability_requirement_from_js(
    req: CapabilityRequirementJs,
) -> napi::Result<CapabilityRequirement> {
    fn weight(name: &str, v: Option<f64>) -> napi::Result<f32> {
        match v {
            None => Ok(0.0),
            Some(w) if w.is_finite() => Ok(w as f32),
            Some(w) => Err(napi::Error::new(
                napi::Status::InvalidArg,
                format!(
                    "capability requirement weight '{name}' must be a finite \
                     number, got {w}; finite values outside [0, 1] are clamped, \
                     but NaN and Infinity have no meaningful clamp"
                ),
            )),
        }
    }

    let prefer_more_memory = weight("preferMoreMemory", req.prefer_more_memory)?;
    let prefer_more_vram = weight("preferMoreVram", req.prefer_more_vram)?;
    let prefer_faster_inference = weight("preferFasterInference", req.prefer_faster_inference)?;
    let prefer_loaded_models = weight("preferLoadedModels", req.prefer_loaded_models)?;

    Ok(
        CapabilityRequirement::from_filter(capability_filter_from_js(req.filter)?)
            .prefer_memory(prefer_more_memory)
            .prefer_vram(prefer_more_vram)
            .prefer_speed(prefer_faster_inference)
            .prefer_loaded(prefer_loaded_models),
    )
}

// =========================================================================
// Scope filter (reserved-tag discovery filter)
// =========================================================================

/// JS-side representation of [`net::adapter::net::behavior::capability::ScopeFilter`].
///
/// Tagged union by `kind`:
/// - `{ kind: 'any' }` — every non-`SubnetLocal` peer.
/// - `{ kind: 'globalOnly' }` — only peers with no `scope:*` tag.
/// - `{ kind: 'sameSubnet' }` — peers in the caller's subnet.
/// - `{ kind: 'tenant', tenant: '<id>' }` — that tenant + Global.
/// - `{ kind: 'tenants', tenants: ['<id>', ...] }` — any of the
///   listed tenants + Global.
/// - `{ kind: 'region', region: '<name>' }` — that region + Global.
/// - `{ kind: 'regions', regions: ['<name>', ...] }` — any of the
///   listed regions + Global.
///
/// An unrecognized `kind`, or a missing/empty required selector, is
/// REJECTED with a `napi::Error` — see [`scope_filter_from_js`] for why
/// widening to `'any'` was the wrong default. The TypeScript layer's
/// tagged union catches the same mistakes at compile time; this is the
/// runtime boundary for raw-JS and native callers.
#[napi(object)]
pub struct ScopeFilterJs {
    pub kind: String,
    pub tenant: Option<String>,
    pub tenants: Option<Vec<String>>,
    pub region: Option<String>,
    pub regions: Option<Vec<String>>,
}

/// Owned form of [`net::adapter::net::behavior::capability::ScopeFilter`]
/// — the core enum borrows `&str` slices, which can't cross the NAPI
/// boundary. Callers convert the JS POJO into this owned shape, then
/// run the query inside [`with_scope_filter`] so the closure gets a
/// borrowed view that's alive for the duration of the call.
pub enum ScopeFilterOwned {
    Any,
    GlobalOnly,
    SameSubnet,
    Tenant(String),
    Tenants(Vec<String>),
    Region(String),
    Regions(Vec<String>),
}

/// Run `f` with a borrowed [`ScopeFilter`] projected from `owned`.
/// Encapsulates the `Vec<String>` → `Vec<&str>` → `&[&str]` chain
/// the core enum requires for its multi-element variants. The
/// intermediate borrows live on this function's stack so the slice
/// stays valid for the entire `f` call.
pub fn with_scope_filter<R>(
    owned: &ScopeFilterOwned,
    f: impl FnOnce(&net::adapter::net::behavior::capability::ScopeFilter<'_>) -> R,
) -> R {
    use net::adapter::net::behavior::capability::ScopeFilter as F;
    match owned {
        ScopeFilterOwned::Any => f(&F::Any),
        ScopeFilterOwned::GlobalOnly => f(&F::GlobalOnly),
        ScopeFilterOwned::SameSubnet => f(&F::SameSubnet),
        ScopeFilterOwned::Tenant(t) => f(&F::Tenant(t.as_str())),
        ScopeFilterOwned::Tenants(ts) => {
            let refs: Vec<&str> = ts.iter().map(|s| s.as_str()).collect();
            f(&F::Tenants(refs.as_slice()))
        }
        ScopeFilterOwned::Region(r) => f(&F::Region(r.as_str())),
        ScopeFilterOwned::Regions(rs) => {
            let refs: Vec<&str> = rs.iter().map(|s| s.as_str()).collect();
            f(&F::Regions(refs.as_slice()))
        }
    }
}

/// Convert a JS scope filter POJO to the owned form.
///
/// Errors for a POJO that is well-formed but carries no usable
/// selector: an unrecognized `kind`, a missing/empty required selector,
/// or a list that is empty once empty entries are removed.
///
/// These three shapes all used to collapse to [`ScopeFilterOwned::Any`]
/// on the reasoning that an empty tenant id could never match a real
/// tenant tag. But `Any` is the BROADEST filter — every
/// non-`SubnetLocal` peer in the mesh — so a caller whose tenant id
/// arrived empty silently queried everything and selected a provider
/// from it. A narrowing filter that cannot narrow must fail, not widen.
///
/// `GlobalOnly` is deliberately not the fallback either: it would still
/// return every unscoped provider. The caller asked to narrow by an
/// identity it did not supply; the honest answers are an error or no
/// matches.
///
/// The TS `scopeFilterToNapi` helper is exhaustive over the declared
/// union, so typed callers cannot reach these arms; this is the runtime
/// boundary for raw-JS and native callers.
pub fn scope_filter_from_js(f: ScopeFilterJs) -> napi::Result<ScopeFilterOwned> {
    fn clean(v: Vec<String>) -> Option<Vec<String>> {
        let cleaned: Vec<String> = v.into_iter().filter(|s| !s.is_empty()).collect();
        (!cleaned.is_empty()).then_some(cleaned)
    }
    fn missing<T>(kind: &str, key: &str) -> napi::Result<T> {
        Err(napi::Error::from_reason(format!(
            "scope filter {{ kind: '{kind}' }} requires a non-empty '{key}'; \
             refusing to widen the query to the whole mesh"
        )))
    }

    let filter = match f.kind.as_str() {
        "any" => ScopeFilterOwned::Any,
        // Both spellings, matching `scope_filter_from_py` and the C
        // ABI's `scope_filter_from_json`. This converter previously
        // took camelCase only, so a caller reaching the NAPI boundary
        // with the snake_case spelling the other two bindings accept
        // fell through to the `_ => Any` arm and silently queried the
        // whole mesh.
        "global_only" | "globalOnly" => ScopeFilterOwned::GlobalOnly,
        "same_subnet" | "sameSubnet" => ScopeFilterOwned::SameSubnet,
        "tenant" => match f.tenant {
            Some(t) if !t.is_empty() => ScopeFilterOwned::Tenant(t),
            _ => return missing("tenant", "tenant"),
        },
        "tenants" => match f.tenants.and_then(clean) {
            Some(ts) => ScopeFilterOwned::Tenants(ts),
            None => return missing("tenants", "tenants"),
        },
        "region" => match f.region {
            Some(r) if !r.is_empty() => ScopeFilterOwned::Region(r),
            _ => return missing("region", "region"),
        },
        "regions" => match f.regions.and_then(clean) {
            Some(rs) => ScopeFilterOwned::Regions(rs),
            None => return missing("regions", "regions"),
        },
        other => {
            return Err(napi::Error::from_reason(format!(
                "unknown scope filter kind '{other}'; expected one of: any, \
                 globalOnly, sameSubnet, tenant, tenants, region, regions"
            )))
        }
    };
    Ok(filter)
}

// =========================================================================
// Small helper exported to JS for TS-side vendor-string normalization.
// =========================================================================

/// Normalize a user-supplied GPU vendor string to the canonical
/// lowercase form used on-wire (`nvidia` | `amd` | `intel` | `apple` |
/// `qualcomm` | `unknown`). Unknown / misspelled inputs collapse to
/// `"unknown"`.
#[napi]
pub fn normalize_gpu_vendor(vendor: String) -> String {
    gpu_vendor_to_string(parse_gpu_vendor(&vendor))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression for a cubic-flagged P2: JS-supplied u32 values
    /// wider than u16::MAX silently wrapped via `as u16`, turning
    /// 65536 cores into 0 cores on the wire. Every conversion site
    /// now routes through `saturating_u16`, which clamps to
    /// `u16::MAX`.
    #[test]
    fn saturating_u16_clamps_at_u16_max() {
        assert_eq!(saturating_u16(0), 0);
        assert_eq!(saturating_u16(42), 42);
        assert_eq!(saturating_u16(u16::MAX as u32), u16::MAX);
        assert_eq!(saturating_u16(u16::MAX as u32 + 1), u16::MAX);
        assert_eq!(saturating_u16(u32::MAX), u16::MAX);
    }

    #[test]
    fn hardware_from_js_saturates_overflow_cpu_fields() {
        // 70_000 > u16::MAX (65_535). Pre-fix: 70_000 as u16 = 4464.
        // Post-fix: saturates to 65_535.
        let h = HardwareJs {
            cpu_cores: Some(70_000),
            cpu_threads: Some(200_000),
            memory_gb: None,
            gpu: None,
            additional_gpus: None,
            storage_gb: None,
            network_gbps: None,
            accelerators: None,
        };
        // Fallible since the modality-parsing fail-closed change; this
        // input carries no modalities, so the only way it errors is a
        // regression in a field this test is not about.
        let hw = hardware_from_js(h).expect("valid hardware");
        assert_eq!(hw.cpu_cores, u16::MAX);
        assert_eq!(hw.cpu_threads, u16::MAX);
    }

    fn empty_filter_js() -> CapabilityFilterJs {
        CapabilityFilterJs {
            require_tags: None,
            require_models: None,
            require_tools: None,
            min_memory_gb: None,
            require_gpu: None,
            gpu_vendor: None,
            min_vram_gb: None,
            min_context_length: None,
            require_modalities: None,
        }
    }

    fn requirement_js(weights: [Option<f64>; 4]) -> CapabilityRequirementJs {
        CapabilityRequirementJs {
            filter: empty_filter_js(),
            prefer_more_memory: weights[0],
            prefer_more_vram: weights[1],
            prefer_faster_inference: weights[2],
            prefer_loaded_models: weights[3],
        }
    }

    /// An absent weight means "don't consult this axis", which is
    /// weight zero — not some default preference.
    #[test]
    fn requirement_defaults_absent_weights_to_zero() {
        let req = capability_requirement_from_js(requirement_js([None; 4])).expect("convert");
        assert_eq!(req.prefer_more_memory, 0.0);
        assert_eq!(req.prefer_more_vram, 0.0);
        assert_eq!(req.prefer_faster_inference, 0.0);
        assert_eq!(req.prefer_loaded_models, 0.0);
    }

    /// Each weight must land on its own axis. Distinct values catch a
    /// transposition that four equal values would hide.
    #[test]
    fn requirement_passes_each_finite_weight_to_its_own_axis() {
        let req = capability_requirement_from_js(requirement_js([
            Some(0.25),
            Some(0.5),
            Some(0.75),
            Some(1.0),
        ]))
        .expect("convert");
        assert_eq!(req.prefer_more_memory, 0.25);
        assert_eq!(req.prefer_more_vram, 0.5);
        assert_eq!(req.prefer_faster_inference, 0.75);
        assert_eq!(req.prefer_loaded_models, 1.0);
    }

    /// Finite out-of-range values clamp in the core, so Node, Python,
    /// Go, C and Rust all share one clamp implementation.
    #[test]
    fn requirement_clamps_finite_out_of_range_weights() {
        let req = capability_requirement_from_js(requirement_js([
            Some(-1.0),
            Some(2.0),
            Some(1e300),
            Some(-0.0),
        ]))
        .expect("convert");
        assert_eq!(req.prefer_more_memory, 0.0);
        assert_eq!(req.prefer_more_vram, 1.0);
        assert_eq!(req.prefer_faster_inference, 1.0);
        assert_eq!(req.prefer_loaded_models, 0.0);
    }

    /// `NaN` would survive `clamp` and then lose every score
    /// comparison, turning "strongly prefer this axis" into an
    /// unweighted query. `Infinity` clamps to a value the caller never
    /// wrote. Both are refused at the boundary rather than narrowed.
    #[test]
    fn requirement_rejects_non_finite_weights_on_every_axis() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            for axis in 0..4 {
                let mut weights = [None; 4];
                weights[axis] = Some(bad);
                let err = capability_requirement_from_js(requirement_js(weights))
                    .expect_err("non-finite weight must be rejected");
                assert_eq!(err.status, napi::Status::InvalidArg);
                assert!(
                    err.reason.contains("finite"),
                    "error must name the constraint, got: {}",
                    err.reason
                );
            }
        }
    }

    fn scope_kind(kind: &str) -> ScopeFilterJs {
        ScopeFilterJs {
            kind: kind.into(),
            tenant: None,
            tenants: None,
            region: None,
            regions: None,
        }
    }

    /// Both spellings must resolve, matching `scope_filter_from_py`
    /// and the C ABI. Pre-fix this converter accepted camelCase only,
    /// so `global_only` hit the `_ => Any` arm and widened a
    /// deliberately-narrow query to the entire mesh.
    #[test]
    fn scope_filter_accepts_snake_case_and_camel_case_kinds() {
        for kind in ["global_only", "globalOnly"] {
            assert!(
                matches!(
                    scope_filter_from_js(scope_kind(kind)),
                    Ok(ScopeFilterOwned::GlobalOnly)
                ),
                "kind {kind:?} must resolve to GlobalOnly, not silently widen"
            );
        }
        for kind in ["same_subnet", "sameSubnet"] {
            assert!(
                matches!(
                    scope_filter_from_js(scope_kind(kind)),
                    Ok(ScopeFilterOwned::SameSubnet)
                ),
                "kind {kind:?} must resolve to SameSubnet, not silently widen"
            );
        }
    }

    /// An unrecognized kind must error rather than resolve to `Any`.
    /// `Any` is the broadest filter, so the old fallthrough turned a
    /// typo into a whole-mesh query.
    #[test]
    fn scope_filter_rejects_unknown_kind() {
        assert!(
            scope_filter_from_js(scope_kind("tenat")).is_err(),
            "an unrecognized kind must error, not widen to Any"
        );
    }

    /// A selector that is absent, empty, or an all-empty list carries
    /// no identity to narrow by. Erroring is the point: resolving to
    /// `Any` silently returned every peer in the mesh.
    #[test]
    fn scope_filter_rejects_unusable_selectors() {
        let cases: Vec<(&str, ScopeFilterJs)> = vec![
            ("tenant absent", scope_kind("tenant")),
            (
                "tenant empty",
                ScopeFilterJs {
                    tenant: Some(String::new()),
                    ..scope_kind("tenant")
                },
            ),
            ("tenants absent", scope_kind("tenants")),
            (
                "tenants all-empty",
                ScopeFilterJs {
                    tenants: Some(vec![String::new(), String::new()]),
                    ..scope_kind("tenants")
                },
            ),
            ("region absent", scope_kind("region")),
            (
                "region empty",
                ScopeFilterJs {
                    region: Some(String::new()),
                    ..scope_kind("region")
                },
            ),
            ("regions absent", scope_kind("regions")),
            (
                "regions all-empty",
                ScopeFilterJs {
                    regions: Some(vec![String::new()]),
                    ..scope_kind("regions")
                },
            ),
        ];
        for (label, input) in cases {
            assert!(
                scope_filter_from_js(input).is_err(),
                "{label}: must error rather than widen to Any"
            );
        }
    }

    /// The narrowing path still works, and empty entries are dropped
    /// from a list that retains at least one real selector.
    #[test]
    fn scope_filter_keeps_usable_selectors_and_drops_empty_entries() {
        assert!(matches!(
            scope_filter_from_js(ScopeFilterJs {
                tenant: Some("oem-123".into()),
                ..scope_kind("tenant")
            }),
            Ok(ScopeFilterOwned::Tenant(t)) if t == "oem-123"
        ));
        assert!(matches!(
            scope_filter_from_js(ScopeFilterJs {
                tenants: Some(vec![String::new(), "oem-123".into()]),
                ..scope_kind("tenants")
            }),
            Ok(ScopeFilterOwned::Tenants(ts)) if ts == vec!["oem-123".to_string()]
        ));
    }

    #[test]
    fn gpu_info_from_js_saturates_overflow_compute_and_tensor_fields() {
        let g = GpuInfoJs {
            vendor: Some("nvidia".into()),
            model: "test".into(),
            vram_gb: 0,
            compute_units: Some(90_000),
            tensor_cores: Some(u32::MAX),
            fp16_tflops_x10: None,
        };
        let info = gpu_info_from_js(g);
        assert_eq!(info.compute_units, u16::MAX);
        assert_eq!(info.tensor_cores, u16::MAX);
    }
}
