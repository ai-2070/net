// SPDX-License-Identifier: MIT OR Apache-2.0
//! The descriptors this node's own services have declared
//! (`docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`, phase 2).
//!
//! Kept apart from the service registry on purpose. That registry decides
//! which names are announced, and to whom; this one only says what a name
//! declares about itself. A descriptor reaches an announcement only for a
//! name the service registry reports as public, so a descriptor for a
//! private or unregistered service is never sent.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::behavior::capability::CapabilitySet;
use super::behavior::service_descriptor::{ServiceDescriptor, ServiceDescriptorError};

/// Why a service could not be described.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DescribeServiceError {
    /// The descriptor cannot be announced.
    #[error(transparent)]
    Invalid(#[from] ServiceDescriptorError),
    /// The service already has a descriptor. Drop its
    /// [`ServiceDescription`] to declare another.
    #[error("service `{0}` is already described on this node")]
    AlreadyDescribed(String),
    /// With the descriptor, the node's announcement would be refused. The
    /// descriptor was not kept.
    #[error("describing service `{service}` would make this node's announcement unannounceable: {reason}")]
    Unannounceable {
        /// The service.
        service: String,
        /// Why the announcement would be refused.
        reason: String,
    },
}

/// Descriptors by service name, each owned by the declaration that made it.
pub(super) struct ServiceDescriptions {
    declared: parking_lot::Mutex<Declared>,
    /// The node's local-caps change signal: bumped when what this node
    /// would announce may have changed, so the announcer wakes.
    change_signal: Arc<tokio::sync::watch::Sender<u64>>,
}

#[derive(Default)]
struct Declared {
    by_service: BTreeMap<String, Entry>,
    next_token: u64,
}

struct Entry {
    token: u64,
    descriptor: ServiceDescriptor,
    /// `Some` while the declaration is still being checked: the descriptor
    /// holds the name, and is visible to the thread checking it and to
    /// nobody else. See [`ServiceDescriptions::reserve`].
    checking: Option<std::thread::ThreadId>,
}

impl Entry {
    /// Whether the current thread sees this descriptor.
    fn visible(&self) -> bool {
        self.checking
            .is_none_or(|thread| thread == std::thread::current().id())
    }
}

impl ServiceDescriptions {
    pub(super) fn new(change_signal: Arc<tokio::sync::watch::Sender<u64>>) -> Self {
        Self {
            declared: parking_lot::Mutex::new(Declared::default()),
            change_signal,
        }
    }

    /// Hold `service`'s name for `descriptor` without publishing it. The
    /// token names this declaration: only it can publish the descriptor or
    /// take it away again.
    ///
    /// A descriptor has to be checked against what the node would then
    /// announce before anyone else sees it. Published first and checked
    /// second, a descriptor that is about to be refused is briefly part of
    /// the node's announcement: a registration checking its own fit at
    /// that moment is refused because of it, and the announcer may send
    /// it. So a reserved descriptor is applied only for the thread that
    /// reserved it, which is the one running the check, until
    /// [`Self::publish`]. The announcer is not woken.
    pub(super) fn reserve(
        &self,
        service: &str,
        descriptor: ServiceDescriptor,
    ) -> Result<u64, DescribeServiceError> {
        descriptor.validate(service)?;
        let mut declared = self.declared.lock();
        if declared.by_service.contains_key(service) {
            return Err(DescribeServiceError::AlreadyDescribed(service.to_owned()));
        }
        declared.next_token += 1;
        let token = declared.next_token;
        declared.by_service.insert(
            service.to_owned(),
            Entry {
                token,
                descriptor,
                checking: Some(std::thread::current().id()),
            },
        );
        Ok(token)
    }

    /// Publish a reserved descriptor: every reader sees it from here, and
    /// the announcer is woken.
    pub(super) fn publish(&self, service: &str, token: u64) {
        let published = {
            let mut declared = self.declared.lock();
            match declared.by_service.get_mut(service) {
                Some(entry) if entry.token == token && entry.checking.is_some() => {
                    entry.checking = None;
                    true
                }
                _ => false,
            }
        };
        if published {
            self.signal();
        }
    }

    /// [`Self::reserve`] and [`Self::publish`] in one step, for a
    /// descriptor nothing has to check.
    #[cfg(test)]
    pub(super) fn declare(
        &self,
        service: &str,
        descriptor: ServiceDescriptor,
    ) -> Result<u64, DescribeServiceError> {
        let token = self.reserve(service, descriptor)?;
        self.publish(service, token);
        Ok(token)
    }

    /// Forget `service`'s descriptor, if `token` is the declaration that
    /// made it. A stale token (the descriptor was replaced since) does
    /// nothing.
    pub(super) fn withdraw(&self, service: &str, token: u64) -> bool {
        // `Some(was_published)` when this declaration's descriptor was
        // removed.
        let withdrawn = {
            let mut declared = self.declared.lock();
            match declared.by_service.get(service) {
                Some(entry) if entry.token == token => declared
                    .by_service
                    .remove(service)
                    .map(|entry| entry.checking.is_none()),
                _ => None,
            }
        };
        // A descriptor that was never published changed nothing anyone
        // announced: there is nothing to wake the announcer for.
        if withdrawn == Some(true) {
            self.signal();
        }
        withdrawn.is_some()
    }

    /// What `service` declares, if anything.
    pub(super) fn get(&self, service: &str) -> Option<ServiceDescriptor> {
        self.declared
            .lock()
            .by_service
            .get(service)
            .filter(|entry| entry.visible())
            .map(|entry| entry.descriptor.clone())
    }

    /// `caps` with the descriptor of every service in `public` that has
    /// one, and with nothing about any service in `private`: whatever a
    /// caller's baseline said about a private service's descriptor is
    /// removed, as its `nrpc:` tag is.
    pub(super) fn apply(
        &self,
        public: &[String],
        private: &[String],
        mut caps: CapabilitySet,
    ) -> CapabilitySet {
        for service in private {
            caps = ServiceDescriptor::clear(service, caps);
        }
        let declared = self.declared.lock();
        if declared.by_service.is_empty() {
            return caps;
        }
        for service in public {
            if let Some(entry) = declared.by_service.get(service).filter(|e| e.visible()) {
                caps = entry.descriptor.apply(service, caps);
            }
        }
        caps
    }

    fn signal(&self) {
        self.change_signal.send_modify(|g| *g = g.wrapping_add(1));
    }
}

/// A service's declared descriptor, for as long as this is held. Dropping
/// it withdraws the descriptor; the service itself keeps running, and is
/// announced by name alone from the next announcement on.
#[must_use = "dropping a ServiceDescription withdraws the descriptor at once; \
              bind it for as long as the service should be described"]
pub struct ServiceDescription {
    pub(super) descriptions: Arc<ServiceDescriptions>,
    pub(super) service: String,
    pub(super) token: u64,
}

impl ServiceDescription {
    /// The service described.
    pub fn service(&self) -> &str {
        &self.service
    }
}

impl std::fmt::Debug for ServiceDescription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceDescription")
            .field("service", &self.service)
            .finish_non_exhaustive()
    }
}

impl Drop for ServiceDescription {
    fn drop(&mut self) {
        self.descriptions.withdraw(&self.service, self.token);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::service_descriptor::AnnouncedService;

    fn registry() -> (ServiceDescriptions, tokio::sync::watch::Receiver<u64>) {
        let (tx, rx) = tokio::sync::watch::channel(0u64);
        (ServiceDescriptions::new(Arc::new(tx)), rx)
    }

    fn on_contract(contract: &str) -> ServiceDescriptor {
        ServiceDescriptor::new().with_contract(contract)
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| (*n).to_owned()).collect()
    }

    /// The property the split from the service registry rests on: a
    /// descriptor is applied only for a name passed as public.
    #[test]
    fn only_a_public_services_descriptor_is_applied() {
        let (descriptions, _rx) = registry();
        for service in ["open", "private", "unserved"] {
            descriptions.declare(service, on_contract("2")).unwrap();
        }
        let base = CapabilitySet::new().add_tag("nrpc:open");
        let caps = descriptions.apply(&names(&["open"]), &names(&["private"]), base);
        assert!(caps.has_tag("nrpc-contract:open=2"));
        let rendered: Vec<String> = caps.tags.iter().map(|t| t.to_string()).collect();
        assert!(
            !rendered
                .iter()
                .any(|t| t.contains("private") || t.contains("unserved")),
            "{rendered:?}"
        );
    }

    /// A private service's name must not reach the plaintext set through a
    /// descriptor a caller left in its baseline, any more than through its
    /// `nrpc:` tag.
    #[test]
    fn baseline_residue_about_a_private_service_is_removed() {
        let (descriptions, _rx) = registry();
        let residue = ServiceDescriptor::new()
            .with_output_schema(r#"{"type":"object"}"#)
            .with_contract("1")
            .apply("private", CapabilitySet::new());
        assert!(!residue.metadata.is_empty() && !residue.tags.is_empty());
        let caps = descriptions.apply(&[], &names(&["private"]), residue);
        assert!(caps.metadata.is_empty(), "{:?}", caps.metadata);
        assert!(caps.tags.is_empty(), "{:?}", caps.tags);
    }

    /// A registration is authoritative over what a baseline says about the
    /// same service.
    #[test]
    fn a_declared_descriptor_replaces_baseline_residue() {
        let (descriptions, _rx) = registry();
        descriptions.declare("svc", on_contract("3")).unwrap();
        let base = on_contract("1").apply("svc", CapabilitySet::new().add_tag("nrpc:svc"));
        let caps = descriptions.apply(&names(&["svc"]), &[], base);
        assert_eq!(
            AnnouncedService::read("svc", &caps)
                .unwrap()
                .contract
                .as_deref(),
            Some("3")
        );
        assert!(!caps.has_tag("nrpc-contract:svc=1"));
    }

    #[test]
    fn one_descriptor_per_service_owned_by_its_declaration() {
        let (descriptions, mut rx) = registry();
        let first = descriptions.declare("svc", on_contract("1")).unwrap();
        assert!(rx.has_changed().unwrap(), "declaring wakes the announcer");
        rx.mark_unchanged();
        assert_eq!(
            descriptions.declare("svc", on_contract("2")),
            Err(DescribeServiceError::AlreadyDescribed("svc".into()))
        );
        assert!(!rx.has_changed().unwrap(), "a refusal changes nothing");

        assert!(descriptions.withdraw("svc", first));
        assert!(rx.has_changed().unwrap(), "withdrawing wakes the announcer");
        let second = descriptions.declare("svc", on_contract("2")).unwrap();
        // The first declaration's handle, dropped late, must not take the
        // second one's descriptor with it.
        assert!(!descriptions.withdraw("svc", first));
        assert_eq!(descriptions.get("svc"), Some(on_contract("2")));
        assert!(descriptions.withdraw("svc", second));
        assert_eq!(descriptions.get("svc"), None);
    }

    #[test]
    fn an_invalid_descriptor_is_not_kept() {
        let (descriptions, rx) = registry();
        assert!(matches!(
            descriptions.declare("svc", ServiceDescriptor::new().with_output_schema("[")),
            Err(DescribeServiceError::Invalid(_))
        ));
        assert_eq!(descriptions.get("svc"), None);
        assert!(!rx.has_changed().unwrap());
    }

    /// A descriptor being checked is not part of what the node announces.
    /// It holds its name, and the thread checking it sees it applied; every
    /// other thread sees the node as it was, and the announcer is not
    /// woken. Refused, it leaves without anyone having seen it; published,
    /// everyone sees it and the announcer is woken once.
    ///
    /// Inverse: make `Entry::visible` return `true` — the other thread sees
    /// the reserved descriptor.
    #[test]
    fn a_descriptor_being_checked_is_seen_only_by_its_checker() {
        let (descriptions, rx) = registry();
        let descriptions = Arc::new(descriptions);
        let applied = |descriptions: &ServiceDescriptions| {
            descriptions
                .apply(
                    &names(&["svc"]),
                    &[],
                    CapabilitySet::new().add_tag("nrpc:svc"),
                )
                .has_tag("nrpc-contract:svc=2")
        };
        let elsewhere = |descriptions: &Arc<ServiceDescriptions>| {
            let descriptions = Arc::clone(descriptions);
            std::thread::spawn(move || {
                let applied = descriptions
                    .apply(
                        &names(&["svc"]),
                        &[],
                        CapabilitySet::new().add_tag("nrpc:svc"),
                    )
                    .has_tag("nrpc-contract:svc=2");
                (applied, descriptions.get("svc").is_some())
            })
            .join()
            .unwrap()
        };
        let signalled = |rx: &tokio::sync::watch::Receiver<u64>| *rx.borrow();

        let token = descriptions.reserve("svc", on_contract("2")).unwrap();
        assert!(
            applied(&descriptions),
            "the checker sees what it is checking"
        );
        assert_eq!(elsewhere(&descriptions), (false, false));
        assert_eq!(signalled(&rx), 0, "the announcer is not woken");
        // The name is held: a second declaration cannot take it.
        assert!(matches!(
            descriptions.reserve("svc", on_contract("3")),
            Err(DescribeServiceError::AlreadyDescribed(_))
        ));

        // Refused: gone, and nothing was ever announced or signalled.
        assert!(descriptions.withdraw("svc", token));
        assert_eq!(elsewhere(&descriptions), (false, false));
        assert_eq!(signalled(&rx), 0);

        // Accepted: published to everyone, announcer woken once.
        let token = descriptions.reserve("svc", on_contract("2")).unwrap();
        descriptions.publish("svc", token);
        assert_eq!(elsewhere(&descriptions), (true, true));
        assert_eq!(signalled(&rx), 1);
        // Publishing twice, or with a stale token, changes nothing.
        descriptions.publish("svc", token);
        descriptions.publish("svc", token + 99);
        assert_eq!(signalled(&rx), 1);
        assert!(descriptions.withdraw("svc", token));
        assert_eq!(signalled(&rx), 2);
    }
}
