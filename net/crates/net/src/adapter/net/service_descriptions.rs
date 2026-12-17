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
    by_service: BTreeMap<String, (u64, ServiceDescriptor)>,
    next_token: u64,
}

impl ServiceDescriptions {
    pub(super) fn new(change_signal: Arc<tokio::sync::watch::Sender<u64>>) -> Self {
        Self {
            declared: parking_lot::Mutex::new(Declared::default()),
            change_signal,
        }
    }

    /// Keep `descriptor` for `service`. The token names this declaration:
    /// only it can take the descriptor away again.
    pub(super) fn declare(
        &self,
        service: &str,
        descriptor: ServiceDescriptor,
    ) -> Result<u64, DescribeServiceError> {
        descriptor.validate(service)?;
        let token = {
            let mut declared = self.declared.lock();
            if declared.by_service.contains_key(service) {
                return Err(DescribeServiceError::AlreadyDescribed(service.to_owned()));
            }
            declared.next_token += 1;
            let token = declared.next_token;
            declared
                .by_service
                .insert(service.to_owned(), (token, descriptor));
            token
        };
        self.signal();
        Ok(token)
    }

    /// Forget `service`'s descriptor, if `token` is the declaration that
    /// made it. A stale token (the descriptor was replaced since) does
    /// nothing.
    pub(super) fn withdraw(&self, service: &str, token: u64) -> bool {
        let withdrawn = {
            let mut declared = self.declared.lock();
            match declared.by_service.get(service) {
                Some((held, _)) if *held == token => declared.by_service.remove(service).is_some(),
                _ => false,
            }
        };
        if withdrawn {
            self.signal();
        }
        withdrawn
    }

    /// What `service` declares, if anything.
    pub(super) fn get(&self, service: &str) -> Option<ServiceDescriptor> {
        self.declared
            .lock()
            .by_service
            .get(service)
            .map(|(_, descriptor)| descriptor.clone())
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
            if let Some((_, descriptor)) = declared.by_service.get(service) {
                caps = descriptor.apply(service, caps);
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
}
