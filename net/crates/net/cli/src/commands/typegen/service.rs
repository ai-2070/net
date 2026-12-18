// SPDX-License-Identifier: MIT OR Apache-2.0
//! Described nRPC services as a typegen source.
//!
//! A service announces its name and nothing else unless its provider
//! describes it (`Mesh::describe_service`). A described service declares
//! the JSON Schema of its request and its response, so the renderers can
//! turn it into the same typed module they emit for a tool. A tool id *is*
//! an nRPC service name, and the two share the schema IR.
//!
//! What differs from a tool:
//!
//! - **Selection.** Services are opt-in (`--service`, `--all-services`), so
//!   a run that names none generates exactly what it did before.
//! - **The request schema is optional.** A provider may describe only what
//!   it returns.
//! - **A description is a claim.** It is whatever the provider announced;
//!   nothing here or on the mesh checks a call against it.
//! - **Everything in a description is a peer's text.** It ends up in
//!   generated source, so a record is refused unless its name is printable
//!   and its codec, contract and fingerprint are ones a provider could
//!   declare ([`unusable`]). The renderers escape what they write as well;
//!   this is the first of two guards, not the only one.
//! - **The shape is not announced.** A description does not say whether a
//!   service is unary or streaming, so the generated helper is the unary
//!   call. For a streaming service the response type is one item.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use net_sdk::service_descriptor::{
    is_valid_codec, is_valid_contract, is_valid_fingerprint, AnnouncedService,
};
use net_sdk::tool::ToolDescriptor;
use serde::{Deserialize, Serialize};

use crate::deadline::Deadline;
use crate::error::{invalid_args, CliError, ExitCodeKind};

/// How long live discovery watches for the selected descriptions.
const DISCOVERY_BUDGET: Duration = Duration::from_secs(5);

/// A described service as a snapshot pins it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceRecord {
    /// The nRPC service name.
    pub service: String,
    /// The contract version its providers declare.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<String>,
    /// The codec its bodies travel in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    /// JSON Schema of the request body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<String>,
    /// JSON Schema of the response body (of one item, for a streaming
    /// service).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<String>,
    /// The schema fingerprint its providers announce.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    /// How many providers announced this description at capture time.
    #[serde(default)]
    pub node_count: u32,
}

impl ServiceRecord {
    fn from_announced(service: &str, announced: AnnouncedService, node_count: u32) -> Self {
        Self {
            service: service.to_owned(),
            contract: announced.contract,
            codec: announced.codec,
            input_schema: announced.input_schema,
            output_schema: announced.output_schema,
            fingerprint: announced.fingerprint,
            node_count,
        }
    }

    /// The record in the shape the renderers lower schemas from: the
    /// service name as the id and the contract as the version.
    pub(super) fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: self.service.clone(),
            name: self.service.clone(),
            version: self.contract.clone().unwrap_or_default(),
            description: None,
            input_schema: self.input_schema.clone(),
            output_schema: self.output_schema.clone(),
            requires: Vec::new(),
            estimated_time_ms: 0,
            stateless: false,
            streaming: false,
            tags: Vec::new(),
            pricing_terms: None,
            node_count: self.node_count,
        }
    }

    /// Whether a JSON call helper can be generated: the bodies travel as
    /// JSON, or the provider did not say and JSON is what the typed
    /// bindings speak.
    pub(super) fn speaks_json(&self) -> bool {
        self.codec.as_deref().is_none_or(|codec| codec == "json")
    }

    /// The bytes of schema text this record carries.
    pub(super) fn schema_bytes(&self) -> u64 {
        [&self.input_schema, &self.output_schema]
            .into_iter()
            .flatten()
            .map(|schema| schema.len() as u64)
            .sum()
    }
}

/// Whether `name` can be written into generated source and printed to a
/// terminal as it is: not empty, and free of control characters and of the
/// Unicode line terminators (U+2028, U+2029) that end a `//` comment in
/// JavaScript. A service name is a peer's text, and the mesh allows any
/// character in one but `=`.
fn printable(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| !c.is_control() && !matches!(c, '\u{2028}' | '\u{2029}'))
}

/// Why `record` must not be generated from, when something in it is not
/// what a provider could announce. A description read from the mesh is
/// already held to this, except for the service name; a snapshot is a file
/// anyone may have edited.
fn unusable(record: &ServiceRecord) -> Option<&'static str> {
    if !printable(&record.service) {
        return Some("its name is empty or has a control character in it");
    }
    if record.codec.as_deref().is_some_and(|c| !is_valid_codec(c)) {
        return Some("its codec is not a codec name");
    }
    if record
        .contract
        .as_deref()
        .is_some_and(|c| !is_valid_contract(c))
    {
        return Some("its contract is not a contract version");
    }
    if record
        .fingerprint
        .as_deref()
        .is_some_and(|f| !is_valid_fingerprint(f))
    {
        return Some("its fingerprint is not a schema fingerprint");
    }
    None
}

/// Which services a run selects.
#[derive(Clone, Copy)]
pub(super) struct Selection<'a> {
    /// `--service` names (exact).
    pub names: &'a [String],
    /// `--all-services`.
    pub all: bool,
}

impl Selection<'_> {
    /// `true` when the run selects no service at all.
    pub(super) fn is_none(&self) -> bool {
        !self.all && self.names.is_empty()
    }

    fn admits(&self, service: &str) -> bool {
        self.all || self.names.iter().any(|name| name == service)
    }
}

/// The services of a snapshot a run selects, by name. A named service the
/// snapshot does not hold is an error: it was not captured.
pub(super) fn from_snapshot(
    records: Vec<ServiceRecord>,
    selection: Selection<'_>,
) -> Result<Vec<ServiceRecord>, CliError> {
    let missing: Vec<&str> = selection
        .names
        .iter()
        .filter(|name| !records.iter().any(|r| r.service == **name))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Err(invalid_args(format!(
            "the snapshot holds no described service named: {}",
            missing.join(", ")
        )));
    }
    let mut selected: Vec<ServiceRecord> = records
        .into_iter()
        .filter(|r| selection.admits(&r.service))
        .collect();
    // A snapshot is a file: what it holds is checked like what a peer
    // announces. `{:?}` so a hostile name is shown escaped, not printed.
    if let Some((record, reason)) = selected
        .iter()
        .find_map(|r| unusable(r).map(|reason| (r, reason)))
    {
        return Err(invalid_args(format!(
            "the snapshot's service {:?} cannot be generated from: {reason}; no output was \
             written",
            record.service
        )));
    }
    selected.sort_by(|a, b| a.service.cmp(&b.service));
    Ok(selected)
}

/// One provider's announcement of one service.
#[derive(Debug, Clone)]
pub(super) struct Observed {
    provider: u64,
    service: String,
    announced: AnnouncedService,
}

/// Every described service this node currently holds an announcement of.
/// A service announced by name alone declares nothing and is left out.
fn observe(mesh: &net_sdk::Mesh) -> Vec<Observed> {
    let providers: BTreeSet<u64> = mesh
        .inner()
        .capability_fold()
        .with_state(|state| state.entries.keys().map(|(_, node)| *node).collect());
    providers
        .into_iter()
        .flat_map(|provider| {
            mesh.node_services(provider)
                .into_iter()
                .filter(|(_, announced)| !announced.is_empty())
                .map(move |(service, announced)| Observed {
                    provider,
                    service,
                    announced,
                })
        })
        .collect()
}

/// What one look at the mesh settles.
#[derive(Debug)]
enum Look {
    /// Every selected description is held whole and its providers agree.
    Settled(Vec<ServiceRecord>),
    /// Keep watching: a named service is not described yet, or part of a
    /// description has not arrived. The reason is reported if the budget
    /// runs out.
    Waiting(String),
}

/// Judge one observation against the selection. Providers that disagree
/// about a service are an error at once: waiting cannot reconcile them.
fn settle(observed: &[Observed], selection: Selection<'_>) -> Result<Look, CliError> {
    let mut by_service: BTreeMap<&str, Vec<&Observed>> = BTreeMap::new();
    // A name that is not printable is never selected: it could not be typed
    // on a command line, and under `--all-services` it is some peer's text
    // on its way into generated source and this terminal.
    for seen in observed
        .iter()
        .filter(|o| printable(&o.service) && selection.admits(&o.service))
    {
        by_service.entry(&seen.service).or_default().push(seen);
    }

    let missing: Vec<&str> = selection
        .names
        .iter()
        .filter(|name| !by_service.contains_key(name.as_str()))
        .map(String::as_str)
        .collect();

    let mut records = Vec::new();
    let mut incomplete: Vec<String> = Vec::new();
    for (service, mut providers) in by_service {
        providers.sort_by_key(|o| o.provider);
        // A schema travels apart from the service's own entry, so a
        // description can be held in part. Its fingerprint says when it is
        // whole.
        if let Some(partial) = providers
            .iter()
            .find(|o| !o.announced.fingerprint_matches())
        {
            incomplete.push(format!("`{service}` from provider {}", partial.provider));
            continue;
        }
        let first = providers[0];
        if let Some(other) = providers.iter().find(|o| o.announced != first.announced) {
            return Err(invalid_args(format!(
                "providers describe `{service}` differently (provider {}: contract {}, \
                 fingerprint {}; provider {}: contract {}, fingerprint {}); narrow the \
                 selection or reconcile the providers; no output was written",
                first.provider,
                label(&first.announced.contract),
                label(&first.announced.fingerprint),
                other.provider,
                label(&other.announced.contract),
                label(&other.announced.fingerprint),
            )));
        }
        records.push(ServiceRecord::from_announced(
            service,
            first.announced.clone(),
            providers.len() as u32,
        ));
    }

    if !missing.is_empty() {
        return Ok(Look::Waiting(format!(
            "requested services not observed with a description: {}",
            missing.join(", ")
        )));
    }
    if !incomplete.is_empty() {
        return Ok(Look::Waiting(format!(
            "descriptions only partly received: {}",
            incomplete.join(", ")
        )));
    }
    Ok(Look::Settled(records))
}

fn label(value: &Option<String>) -> &str {
    value.as_deref().unwrap_or("none")
}

/// Watch the mesh until the selected descriptions settle. Named services
/// return as soon as all of them have; `--all-services` watches the whole
/// budget, since no look can know it has seen every provider.
pub(super) async fn acquire(
    mesh: &net_sdk::Mesh,
    selection: Selection<'_>,
    deadline: Option<Deadline>,
) -> Result<Vec<ServiceRecord>, CliError> {
    if selection.is_none() {
        return Ok(Vec::new());
    }
    let watch = watch(|| observe(mesh), selection, DISCOVERY_BUDGET);
    let records = match deadline {
        Some(deadline) => deadline.run(watch).await?,
        None => watch.await?,
    };
    check(records, selection)
}

async fn watch(
    mut observe: impl FnMut() -> Vec<Observed>,
    selection: Selection<'_>,
    budget: Duration,
) -> Result<Vec<ServiceRecord>, CliError> {
    let end = tokio::time::Instant::now() + budget;
    loop {
        let look = settle(&observe(), selection)?;
        let now = tokio::time::Instant::now();
        match look {
            Look::Settled(records) if !selection.all || now >= end => return Ok(records),
            Look::Settled(_) => {}
            Look::Waiting(reason) if now >= end => {
                return Err(CliError::new(
                    ExitCodeKind::Timeout,
                    format!(
                        "live discovery budget elapsed; {reason}. This does not prove \
                         mesh-wide absence; no output was written."
                    ),
                ));
            }
            Look::Waiting(_) => {}
        }
        tokio::time::sleep_until((now + Duration::from_millis(200)).min(end)).await;
    }
}

/// Require every selected description to be usable: each schema it carries
/// parses, and a service named on the command line declares at least one.
/// Under `--all-services` a service that declares no schema is left out
/// with a warning, since there is nothing to generate from.
fn check(
    records: Vec<ServiceRecord>,
    selection: Selection<'_>,
) -> Result<Vec<ServiceRecord>, CliError> {
    let mut usable = Vec::with_capacity(records.len());
    for record in records {
        if let Some(reason) = unusable(&record) {
            // Not reachable for what `AnnouncedService::read` returned, which
            // is already held to these rules; kept so nothing that skipped
            // that path reaches a renderer.
            return Err(invalid_args(format!(
                "selected service {:?} cannot be generated from: {reason}; no output was \
                 written",
                record.service
            )));
        }
        for (kind, source) in [
            ("request", record.input_schema.as_deref()),
            ("response", record.output_schema.as_deref()),
        ] {
            if let Some(source) = source {
                super::schema::parse(source).map_err(|e| {
                    invalid_args(format!(
                        "selected service `{}` has an unusable {kind} schema: {e}; no output \
                         was written",
                        record.service
                    ))
                })?;
            }
        }
        if record.input_schema.is_none() && record.output_schema.is_none() {
            if selection.names.contains(&record.service) {
                return Err(invalid_args(format!(
                    "selected service `{}` declares no schema; no output was written",
                    record.service
                )));
            }
            eprintln!(
                "warning: service `{}` declares no schema; skipped.",
                record.service
            );
            continue;
        }
        usable.push(record);
    }
    Ok(usable)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    const REPLY: &str = r#"{"properties":{"summary":{"type":"string"}},"type":"object"}"#;

    /// A whole description of `service`: an output schema, the JSON codec,
    /// and the fingerprint they produce.
    pub(in super::super) fn described(contract: Option<&str>) -> AnnouncedService {
        let descriptor = net_sdk::service_descriptor::ServiceDescriptor::new()
            .with_output_schema(REPLY)
            .with_codec("json");
        AnnouncedService {
            input_schema: None,
            output_schema: Some(REPLY.into()),
            codec: Some("json".into()),
            contract: contract.map(str::to_owned),
            fingerprint: descriptor.fingerprint(),
        }
    }

    pub(in super::super) fn record(service: &str) -> ServiceRecord {
        ServiceRecord::from_announced(service, described(Some("2")), 1)
    }

    fn seen(provider: u64, service: &str, announced: AnnouncedService) -> Observed {
        Observed {
            provider,
            service: service.into(),
            announced,
        }
    }

    fn named(names: &[String]) -> Selection<'_> {
        Selection { names, all: false }
    }

    /// Replicas that announce the same description settle as one record
    /// counting both, and a service nobody selected is not captured.
    #[test]
    fn agreeing_providers_settle_as_one_record() {
        let names = ["summarize".to_string()];
        let observed = [
            seen(9, "summarize", described(Some("2"))),
            seen(2, "summarize", described(Some("2"))),
            seen(2, "other", described(None)),
        ];
        let Look::Settled(records) = settle(&observed, named(&names)).unwrap() else {
            panic!("settled");
        };
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].service, "summarize");
        assert_eq!(records[0].contract.as_deref(), Some("2"));
        assert_eq!(records[0].output_schema.as_deref(), Some(REPLY));
        assert_eq!(records[0].node_count, 2);

        // `--all-services` takes every described service.
        let all = Selection {
            names: &[],
            all: true,
        };
        let Look::Settled(records) = settle(&observed, all).unwrap() else {
            panic!("settled");
        };
        let services: Vec<&str> = records.iter().map(|r| r.service.as_str()).collect();
        assert_eq!(services, ["other", "summarize"]);
    }

    /// Two providers on different contracts are not silently merged, and
    /// not resolved by picking one: the run fails and names both.
    #[test]
    fn providers_that_disagree_fail_closed() {
        let names = ["summarize".to_string()];
        let observed = [
            seen(2, "summarize", described(Some("2"))),
            seen(9, "summarize", described(Some("3"))),
        ];
        let message = settle(&observed, named(&names)).unwrap_err().to_string();
        assert!(message.contains("differently"), "{message}");
        assert!(message.contains("provider 2: contract 2"), "{message}");
        assert!(message.contains("provider 9: contract 3"), "{message}");
    }

    /// A description whose schema has not arrived is waited for, never
    /// generated from: its fingerprint does not match what is held.
    #[test]
    fn a_partly_received_description_is_waited_for() {
        let names = ["summarize".to_string()];
        let mut partial = described(Some("2"));
        partial.output_schema = None;
        let observed = [seen(2, "summarize", partial)];
        let Look::Waiting(reason) = settle(&observed, named(&names)).unwrap() else {
            panic!("waiting");
        };
        assert!(reason.contains("partly received"), "{reason}");
        assert!(reason.contains("provider 2"), "{reason}");

        // A named service nobody describes yet is waited for too.
        let Look::Waiting(reason) = settle(&[], named(&names)).unwrap() else {
            panic!("waiting");
        };
        assert!(reason.contains("summarize"), "{reason}");
    }

    /// The watch returns as soon as a named service settles, and reports a
    /// timeout, with the reason, when it never does.
    #[tokio::test(start_paused = true)]
    async fn the_watch_returns_when_settled_and_times_out_with_the_reason() {
        let names = ["summarize".to_string()];
        let mut looks = 0;
        let records = watch(
            || {
                looks += 1;
                if looks < 3 {
                    Vec::new()
                } else {
                    vec![seen(2, "summarize", described(Some("2")))]
                }
            },
            named(&names),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(looks, 3);

        let error = watch(Vec::new, named(&names), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not observed"), "{error}");
    }

    /// A named service must declare a schema; under `--all-services` one
    /// that declares none is left out. A schema that does not parse fails
    /// the run either way.
    #[test]
    fn a_selected_service_needs_a_usable_schema() {
        let names = ["bare".to_string()];
        let mut bare = record("bare");
        bare.output_schema = None;
        let message = check(vec![bare.clone()], named(&names))
            .unwrap_err()
            .to_string();
        assert!(message.contains("declares no schema"), "{message}");

        let all = Selection {
            names: &[],
            all: true,
        };
        let kept = check(vec![bare, record("summarize")], all).unwrap();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].service, "summarize");

        let mut broken = record("broken");
        broken.output_schema = Some(r##"{"$ref":"#/$defs/Missing"}"##.into());
        let message = check(vec![broken], all).unwrap_err().to_string();
        assert!(message.contains("unusable response schema"), "{message}");
    }

    /// A snapshot is narrowed by name, and a name it does not hold is an
    /// error, not an empty result.
    #[test]
    fn a_snapshot_is_narrowed_by_name() {
        let records = vec![record("b"), record("a")];
        let names = ["b".to_string()];
        let picked = from_snapshot(records.clone(), named(&names)).unwrap();
        assert_eq!(picked.len(), 1);
        assert_eq!(picked[0].service, "b");

        let all = Selection {
            names: &[],
            all: true,
        };
        let picked = from_snapshot(records.clone(), all).unwrap();
        let services: Vec<&str> = picked.iter().map(|r| r.service.as_str()).collect();
        assert_eq!(services, ["a", "b"]);

        let names = ["absent".to_string()];
        assert!(from_snapshot(records, named(&names)).is_err());
    }

    /// Only a JSON service (or one that does not say) gets a call helper.
    #[test]
    fn only_json_services_get_a_helper() {
        let mut service = record("svc");
        assert!(service.speaks_json());
        service.codec = None;
        assert!(service.speaks_json());
        service.codec = Some("postcard".into());
        assert!(!service.speaks_json());
    }

    /// A description is a peer's text on its way into generated source. A
    /// service whose name carries a line break, or whose codec, contract or
    /// fingerprint is not one a provider could declare, is never generated
    /// from: not selected from the mesh, and refused from a snapshot.
    ///
    /// Inverse: drop the `printable` test from `settle` — the hostile
    /// service settles as a record under `--all-services`.
    #[test]
    fn a_description_that_could_inject_into_generated_source_is_refused() {
        let all = Selection {
            names: &[],
            all: true,
        };
        let hostile_name = "a\nglobalThis.NAMED = 1;//";

        // From the mesh: an unprintable name is not selected at all.
        let observed = [
            seen(2, hostile_name, described(None)),
            seen(2, "a\u{2028}b", described(None)),
            seen(2, "honest", described(None)),
        ];
        let Look::Settled(records) = settle(&observed, all).unwrap() else {
            panic!("settled");
        };
        let services: Vec<&str> = records.iter().map(|r| r.service.as_str()).collect();
        assert_eq!(services, ["honest"]);

        // Every field, wherever the record came from.
        let mut by_name = record("ok");
        by_name.service = hostile_name.into();
        let mut by_codec = record("ok");
        by_codec.codec = Some("x`\nglobalThis.PWNED = 1;//".into());
        let mut by_contract = record("ok");
        by_contract.contract = Some("2\n//".into());
        let mut by_fingerprint = record("ok");
        by_fingerprint.fingerprint = Some("zz".into());
        for hostile in [by_name, by_codec, by_contract, by_fingerprint] {
            assert!(unusable(&hostile).is_some(), "{hostile:?}");
            let from_file = from_snapshot(vec![hostile.clone()], all).unwrap_err();
            let message = from_file.to_string();
            assert!(message.contains("cannot be generated from"), "{message}");
            // The refusal itself does not print the name raw.
            assert!(!message.contains('\n'), "{message:?}");
            assert!(check(vec![hostile], all).is_err());
        }
        assert_eq!(unusable(&record("acme/summarize.v1")), None);
    }
}
