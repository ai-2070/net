// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bringing a call to a function over HTTPS, once. What comes back says whether the
//! function ran, did not run, or may have run, and that is never improved upon.
//!
//! The endpoint is named by whoever registered it. So the forward looks the name up
//! itself and connects only to an address that it has checked: a name that passed the
//! scope may still point into the forward's own network.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ed25519_dalek::SigningKey;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::{Client, Response, StatusCode};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::CertificateDer;

use crate::contract::{
    self, Caller, Code, Delivery, DeliveryReply, APPLICATION_STATUSES, CONTRACT, RESERVED_STATUSES,
    UNARY,
};
use crate::endpoint::{Endpoint, HostPolicy, PrivateHost};

/// What the function's code gets instead of a status that only the forward may use.
pub const HANDLER_FAILED: u16 = 0x8001;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// What became of a delivery.
#[derive(Debug, PartialEq, Eq)]
pub enum Delivered {
    /// The function answered.
    Ok(Bytes),
    /// The function failed, and said how.
    AppError {
        /// An application status.
        code: u16,
        /// For people.
        message: String,
    },
    /// The function did not run.
    NotRun(String),
    /// It may have run.
    Unknown(String),
}

/// What is delivered, and for whom.
pub struct Parcel<'a> {
    /// The deployment.
    pub deployment: &'a str,
    /// The capability.
    pub capability: &'a str,
    /// The registration it was called under.
    pub generation: u64,
    /// When the caller has stopped waiting for sure, Unix milliseconds.
    pub deadline_at: u64,
    /// Who called.
    pub caller: Caller,
    /// The request.
    pub payload: &'a [u8],
}

/// Delivers to the endpoints that the operator allows.
pub struct Courier {
    key: SigningKey,
    forward: [u8; 32],
    payload_bytes: usize,
    public: Client,
    private: HashMap<String, Client>,
}

impl Courier {
    /// For the forward with `key`.
    pub fn new(key: SigningKey, hosts: &HostPolicy, payload_bytes: usize) -> Result<Self, String> {
        let mut private = HashMap::new();
        for host in &hosts.private {
            private.insert(host.host.clone(), private_client(host)?);
        }
        Ok(Self {
            forward: key.verifying_key().to_bytes(),
            key,
            payload_bytes,
            public: client(PublicOnly, roots())?,
            private,
        })
    }

    /// Post `parcel` to `endpoint`, once. `now` is the time, Unix milliseconds.
    pub async fn deliver(&self, endpoint: &Endpoint, parcel: Parcel<'_>, now: u64) -> Delivered {
        let Some(left) = parcel.deadline_at.checked_sub(now).filter(|ms| *ms > 0) else {
            return Delivered::NotRun("the deadline has passed".into());
        };
        let (mut call_id, mut nonce) = ([0u8; 16], [0u8; 16]);
        if getrandom::fill(&mut call_id).is_err() || getrandom::fill(&mut nonce).is_err() {
            return Delivered::NotRun("no randomness".into());
        }
        let call_id = hex::encode(call_id);
        let delivery = Delivery {
            contract: CONTRACT,
            call_shape: UNARY.into(),
            deployment: parcel.deployment.into(),
            capability: parcel.capability.into(),
            generation: parcel.generation,
            call_id: call_id.clone(),
            deadline_at: parcel.deadline_at,
            caller: parcel.caller,
            payload_b64: contract::encode_payload(parcel.payload),
        };
        let Ok(body) = serde_json::to_vec(&delivery) else {
            return Delivered::NotRun("not encodable".into());
        };
        let signed =
            contract::delivery_transcript(&self.forward, parcel.deployment, now, &nonce, &body);
        let client = self.private.get(&endpoint.host).unwrap_or(&self.public);
        let request = client
            .post(endpoint.url.clone())
            .timeout(Duration::from_millis(left))
            .header("content-type", "application/json")
            .header(contract::H_FORWARD, hex::encode(self.forward))
            .header(contract::H_TIMESTAMP, now.to_string())
            .header(contract::H_NONCE, hex::encode(nonce))
            .header(contract::H_SIGNATURE, contract::sign(&self.key, &signed))
            .body(body);
        match request.send().await {
            Ok(response) => self.read(response, &call_id).await,
            // Nothing can have been sent without a connection.
            Err(e) if e.is_connect() || e.is_builder() => Delivered::NotRun(reason(&e)),
            Err(e) => Delivered::Unknown(reason(&e)),
        }
    }

    async fn read(&self, mut response: Response, call_id: &str) -> Delivered {
        let status = response.status();
        let wrapper = response.headers().get(contract::H_WRAPPER);
        if wrapper.is_none_or(|v| v != "1") {
            // With these the platform says that it did not run the function. Any other,
            // also a redirect, may come from after that.
            return match status {
                StatusCode::FORBIDDEN
                | StatusCode::NOT_FOUND
                | StatusCode::PAYLOAD_TOO_LARGE
                | StatusCode::TOO_MANY_REQUESTS => Delivered::NotRun(format!("platform: {status}")),
                _ => Delivered::Unknown(format!("not the function's answer: {status}")),
            };
        }
        let limit = contract::body_bytes(self.payload_bytes);
        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if body.len() + chunk.len() <= limit => {
                    body.extend_from_slice(&chunk);
                }
                Ok(Some(_)) => return Delivered::Unknown("the answer is too long".into()),
                Ok(None) => break,
                Err(e) => return Delivered::Unknown(reason(&e)),
            }
        }
        self.understand(status.as_u16(), &body, call_id)
    }

    /// What an answer with the wrapper's header says about the call `call_id`.
    fn understand(&self, status: u16, body: &[u8], call_id: &str) -> Delivered {
        let bad = || Delivered::Unknown("not an answer of this contract".into());
        if status != 200 {
            return bad();
        }
        match contract::parse::<DeliveryReply>(body) {
            Ok(DeliveryReply::Ok {
                call_id: id,
                payload_b64,
                ..
            }) if id == call_id => match contract::payload(&payload_b64, self.payload_bytes) {
                Ok(payload) => Delivered::Ok(payload.into()),
                Err(_) => bad(),
            },
            Ok(DeliveryReply::AppError {
                call_id: id,
                code,
                message,
                ..
            }) if id == call_id => Delivered::AppError {
                code: if APPLICATION_STATUSES.contains(&code) && !RESERVED_STATUSES.contains(&code)
                {
                    code
                } else {
                    HANDLER_FAILED
                },
                message,
            },
            // It has no call id where the wrapper could not read the delivery.
            Ok(DeliveryReply::Refused {
                call_id: id, code, ..
            }) if id == call_id || id.is_empty() => {
                Delivered::NotRun(format!("the function's wrapper: {}", code.as_str()))
            }
            _ => bad(),
        }
    }
}

fn reason(e: &reqwest::Error) -> String {
    // Without the URL, which the caller has no business to know.
    let what = match (e.is_timeout(), e.is_connect()) {
        (true, true) => "no connection in time",
        (true, false) => "no answer in time",
        (false, true) => "no connection",
        (false, false) => "the connection was lost",
    };
    what.into()
}

fn roots() -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned());
    roots
}

fn private_client(host: &PrivateHost) -> Result<Client, String> {
    let roots = match &host.root {
        None => roots(),
        // Only that one: a public authority has no say about a private name.
        Some(path) => {
            let wrong = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
            let mut roots = rustls::RootCertStore::empty();
            let root = CertificateDer::from_pem_file(path).map_err(|e| wrong(&e))?;
            roots.add(root).map_err(|e| wrong(&e))?;
            roots
        }
    };
    client(Pinned(host.addr), roots)
}

fn client(
    resolver: impl Resolve + 'static,
    roots: rustls::RootCertStore,
) -> Result<Client, String> {
    // Deprecated for want of post-quantum key exchange, without a replacement for
    // those who use ring. As in `net-payments`.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    Client::builder()
        .use_preconfigured_tls(tls)
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        // Not from the environment either. A proxy would do the lookup for us.
        .no_proxy()
        .retry(reqwest::retry::never())
        .dns_resolver(Arc::new(resolver))
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .map_err(|e| e.to_string())
}

/// Goes where the operator said, without a lookup.
struct Pinned(SocketAddr);

impl Resolve for Pinned {
    fn resolve(&self, _: Name) -> Resolving {
        let addrs: Addrs = Box::new(std::iter::once(self.0));
        Box::pin(std::future::ready(Ok(addrs)))
    }
}

/// Looks a name up, and refuses it if any of its addresses is not public. One bad
/// address is enough: which one a connection takes would be left to chance, or to
/// whoever runs the name server.
struct PublicOnly;

impl Resolve for PublicOnly {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let found: Vec<SocketAddr> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            let addrs: Addrs = Box::new(all_public(found)?.into_iter());
            Ok(addrs)
        })
    }
}

fn all_public(found: Vec<SocketAddr>) -> Result<Vec<SocketAddr>, Code> {
    if found.is_empty() || !found.iter().all(|a| is_public(a.ip())) {
        return Err(Code::HostNotAllowed);
    }
    Ok(found)
}

/// Whether an address is on the internet. The same ranges as in the payment client's
/// policy (`payments/src/http_policy.rs`), which says why each is there.
fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_v4(ip),
        IpAddr::V6(ip) => match ip.to_ipv4_mapped() {
            Some(ip) => is_public_v4(ip),
            None => is_public_v6(ip),
        },
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_documentation()
        || ip.is_multicast()
        || a == 0
        || a >= 240
        || (a == 100 && (64..128).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 88 && c == 99)
        || (a == 198 && (18..20).contains(&b)))
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    // Global unicast, without what only documents, measures, or tunnels to an IPv4
    // address of somebody's choice.
    (s[0] & 0xe000) == 0x2000
        && !((s[0] == 0x2001 && (s[1] & 0xff00) == 0x0d00)
            || (s[0] == 0x2001 && (s[1] == 0 || s[1] == 2))
            || (s[0] & 0xfff0) == 0x3ff0
            || s[0] == 0x2002)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn courier() -> Courier {
        Courier::new(
            SigningKey::from_bytes(&[3; 32]),
            &HostPolicy::default(),
            1024,
        )
        .unwrap()
    }

    #[test]
    fn a_name_is_refused_for_one_address_inside() {
        let at = |list: &[&str]| {
            let list = list.iter().map(|a| SocketAddr::new(a.parse().unwrap(), 0));
            all_public(list.collect()).is_ok()
        };
        assert!(at(&["1.1.1.1", "2606:4700::1111"]));
        assert!(!at(&[]));
        for inside in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "192.0.0.8",
            "198.18.0.1",
            "0.0.0.0",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:10.0.0.1",
            "::ffff:169.254.169.254",
            "64:ff9b::a00:1",
            "fc00::1",
            "fd00:ec2::254",
            "fe80::1",
            "ff02::1",
            "2001:db8::1",
            "2001:0:1::1",
            "2002:a00:1::",
            "4000::1",
        ] {
            assert!(!at(&[inside]), "{inside}");
            assert!(!at(&["1.1.1.1", inside]), "{inside}");
        }
    }

    #[tokio::test]
    async fn the_lookup_itself_refuses() {
        let found = PublicOnly.resolve("localhost".parse().unwrap()).await;
        let why = found.err().expect("localhost is inside").to_string();
        assert!(why.contains(Code::HostNotAllowed.as_str()), "{why}");
    }

    #[test]
    fn an_answer_counts_only_for_its_own_call() {
        let courier = courier();
        let says = |body: &str| courier.understand(200, body.as_bytes(), "aa");
        let ok = r#"{"contract":1,"outcome":"ok","call_id":"aa","payload_b64":"aGk="}"#;
        assert_eq!(says(ok), Delivered::Ok(Bytes::from_static(b"hi")));
        assert!(matches!(
            courier.understand(500, ok.as_bytes(), "aa"),
            Delivered::Unknown(_)
        ));
        for bad in [
            ok.replace(r#""aa""#, r#""bb""#),
            ok.replace(r#""contract":1"#, r#""contract":2"#),
            ok.replace("aGk=", "aGk"),
            ok.replace("aGk=", &"AAAA".repeat(400)),
            ok.replace('}', r#","more":1}"#),
            ok.replace(r#""ok""#, r#""fine""#),
            String::new(),
            "[]".into(),
            r#"{"contract":1,"outcome":"refused","call_id":"bb","code":"busy"}"#.into(),
            r#"{"contract":1,"outcome":"app_error","call_id":"","code":32769,"message":""}"#.into(),
        ] {
            assert!(matches!(says(&bad), Delivered::Unknown(_)), "{bad}");
        }
        for id in ["aa", ""] {
            let refused = format!(
                r#"{{"contract":1,"outcome":"refused","call_id":"{id}","code":"stale_request"}}"#
            );
            assert!(matches!(says(&refused), Delivered::NotRun(_)), "{refused}");
        }
    }

    #[test]
    fn a_function_cannot_speak_for_the_forward() {
        let courier = courier();
        for (code, seen) in [
            (0x8002, 0x8002),
            (0xF4FF, 0xF4FF),
            (0xF501, HANDLER_FAILED),
            (0xF502, HANDLER_FAILED),
            (0x0009, HANDLER_FAILED),
        ] {
            let body = format!(
                r#"{{"contract":1,"outcome":"app_error","call_id":"aa","code":{code},"message":"m"}}"#
            );
            let got = courier.understand(200, body.as_bytes(), "aa");
            let message = "m".to_string();
            assert_eq!(
                got,
                Delivered::AppError {
                    code: seen,
                    message
                }
            );
        }
    }
}
