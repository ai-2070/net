// SPDX-License-Identifier: MIT OR Apache-2.0
//! A function's own call into the mesh, under the identity that is hosted for it.
//! It is sent at most once, and what it came to is told as the mesh told it.

use std::time::Duration;

use bytes::Bytes;
use net_sdk::mesh_rpc::RpcError;
use net_sdk::org::{
    CapabilityAuthorityId, CoarseAdmissionReason, DispatcherScope, OrgClient, OrgDiscoveryError,
    OrgId, OrgReach, OrgSdkError,
};
use tokio::time::Instant;

use crate::contract::{
    self, CheckedInvoke, Code, Denied, Outcome, Unknown, APPLICATION_STATUSES, STATUS_ENDED,
    STATUS_PLATFORM_REJECTED, STATUS_UNKNOWN,
};
use crate::host::Hosted;

impl Hosted {
    /// The clients whose dispatcher grant covers `capability`, the narrowest first.
    fn covering(&self, capability: &str) -> impl Iterator<Item = &OrgClient> {
        let capability = CapabilityAuthorityId::for_tag(&format!("nrpc:{capability}"));
        self.clients
            .iter()
            .filter(move |(scope, _)| match scope {
                DispatcherScope::Exact(exact) => *exact == capability,
                DispatcherScope::Any => true,
            })
            .map(|(_, client)| client)
    }

    /// Whether the organization signed that this identity may call `capability`.
    pub fn may_call(&self, capability: &str) -> bool {
        self.covering(capability).next().is_some()
    }

    /// [`Self::covering`], each kept to the providers of `organization`.
    fn toward<'a>(
        &'a self,
        organization: &[u8; 32],
        capability: &str,
    ) -> impl Iterator<Item = OrgClient> + 'a {
        let organization = OrgId::from_bytes(*organization);
        self.covering(capability)
            .map(move |client| client.toward(organization))
    }

    /// Call one provider, once. All of it, with the way back, is over by `deadline`.
    pub async fn invoke(
        &self,
        call: CheckedInvoke,
        deadline: Instant,
        payload_bytes: usize,
    ) -> Outcome {
        let request = Bytes::from(call.payload);
        for client in self.toward(&call.organization, &call.capability) {
            let left = deadline.saturating_duration_since(Instant::now());
            // Zero would mean the default to the mesh.
            let left = match u64::try_from(left.as_millis()) {
                Ok(ms) if ms > 0 => ms,
                _ => return refused(Code::DeadlineTooShort),
            };
            let call = client.call_bytes_deadline(&call.capability, request.clone(), left, 0);
            let result = tokio::time::timeout(Duration::from_millis(left), call).await;
            return match result {
                Err(_) => unknown(Unknown::Timeout),
                // Refused before anything was sent, so another grant may be tried.
                Ok(Err(OrgSdkError::Credentials(e))) => {
                    tracing::info!(deployment = %self.label, error = %e, "credentials");
                    continue;
                }
                Ok(Err(e)) => failed(&e),
                // It ran, but this is no answer that a client would take.
                Ok(Ok(answer)) if answer.len() > payload_bytes => unknown(Unknown::BadReply),
                Ok(Ok(answer)) => Outcome::Ok {
                    payload_b64: contract::encode_payload(&answer),
                },
            };
        }
        refused(Code::Credentials)
    }

    /// Whom an invocation could choose from.
    pub fn reach(&self, organization: &[u8; 32], capability: &str) -> Result<OrgReach, Code> {
        self.toward(organization, capability)
            .find_map(|client| client.reach(capability).ok())
            .ok_or(Code::Credentials)
    }
}

fn refused(code: Code) -> Outcome {
    Outcome::Refused { code }
}

fn unknown(reason: Unknown) -> Outcome {
    Outcome::Unknown { reason }
}

/// What a failed call says about whether it ran. Whatever is not known to have
/// stopped short of the provider's code may have run.
fn failed(error: &OrgSdkError) -> Outcome {
    let error =
        match error {
            OrgSdkError::Credentials(_) => return refused(Code::Credentials),
            OrgSdkError::Discovery(OrgDiscoveryError::ProviderNotDirect { .. }) => {
                return refused(Code::ProviderNotConnected)
            }
            // It is there, and nothing allows us to call it.
            OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider {
                considered, ..
            }) if *considered > 0 => return refused(Code::Credentials),
            OrgSdkError::Discovery(_) => return refused(Code::NoProvider),
            OrgSdkError::AdmissionDenied(reason) => {
                return Outcome::Denied {
                    reason: match reason {
                        CoarseAdmissionReason::Denied => Denied::Denied,
                        CoarseAdmissionReason::NotSupported => Denied::NotSupported,
                        CoarseAdmissionReason::Unavailable => Denied::Unavailable,
                    },
                }
            }
            OrgSdkError::Rpc(error) => error,
        };
    if error.handler_ran() {
        return unknown(Unknown::BadReply);
    }
    match error {
        RpcError::NoRoute { .. } => refused(Code::ProviderNotConnected),
        RpcError::CapabilityDenied { .. } => Outcome::Denied {
            reason: Denied::Denied,
        },
        RpcError::Timeout { .. } => unknown(Unknown::Timeout),
        RpcError::ServerError {
            status, message, ..
        } => match *status {
            // `RpcStatus::{NotFound, Unauthorized, Timeout, Backpressure, UnknownVersion}`.
            0x0001 | STATUS_ENDED => refused(Code::NoProvider),
            0x0002 => Outcome::Denied {
                reason: Denied::Denied,
            },
            0x0003 => unknown(Unknown::Timeout),
            0x0004 => refused(Code::Busy),
            0x0007 => Outcome::Denied {
                reason: Denied::NotSupported,
            },
            STATUS_PLATFORM_REJECTED => refused(Code::PlatformRejected),
            STATUS_UNKNOWN => unknown(Unknown::ConnectionLost),
            code if APPLICATION_STATUSES.contains(&code) => Outcome::AppError {
                code,
                message: message.clone(),
            },
            // Also `Internal`: a handler that panicked, or a service that stopped
            // while the call may have run.
            _ => unknown(Unknown::BadReply),
        },
        RpcError::Transport(_) | RpcError::Cancelled => unknown(Unknown::ConnectionLost),
        RpcError::Codec { .. } => unknown(Unknown::BadReply),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(status: u16, headers: Vec<(String, Vec<u8>)>) -> String {
        let outcome = failed(&OrgSdkError::Rpc(RpcError::ServerError {
            status,
            message: "m".into(),
            headers,
        }));
        let v = serde_json::to_value(outcome).unwrap();
        let detail = if v["code"].is_null() {
            &v["reason"]
        } else {
            &v["code"]
        };
        format!("{} {detail}", v["outcome"].as_str().unwrap()).replace('"', "")
    }

    #[test]
    fn a_status_is_never_told_as_more_than_it_says() {
        for (code, told) in [
            (0x0001, "refused no_provider"),
            (0x0002, "denied denied"),
            (0x0003, "unknown timeout"),
            (0x0004, "refused busy"),
            (0x0005, "unknown bad_reply"),
            (0x0006, "unknown bad_reply"),
            (0x0007, "denied not_supported"),
            (0x000A, "unknown bad_reply"),
            (0x7FFF, "unknown bad_reply"),
            (0x8000, "app_error 32768"),
            (0xF4FF, "app_error 62719"),
            (STATUS_PLATFORM_REJECTED, "refused platform_rejected"),
            (STATUS_UNKNOWN, "unknown connection_lost"),
            (STATUS_ENDED, "refused no_provider"),
            (0xFFFF, "app_error 65535"),
        ] {
            assert_eq!(status(code, vec![]), told, "{code:#06x}");
        }
        // The same status after the handler ran is no refusal.
        let ran = "nrpc-handler-ran".to_string();
        assert_eq!(status(0x0004, vec![(ran, vec![])]), "unknown bad_reply");
    }
}
