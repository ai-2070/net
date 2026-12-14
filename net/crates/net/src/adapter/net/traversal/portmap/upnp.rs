//! UPnP-IGD client — [`PortMapperClient`] backed by the
//! `igd-next` crate.
//!
//! UPnP-IGD is considerably more ceremony than NAT-PMP. The
//! client:
//!
//! 1. Sends an SSDP `M-SEARCH` multicast to `239.255.255.250:1900`
//!    to discover the router's IGD control URL.
//! 2. Parses the returned device description XML to find the
//!    `WANIPConnection` / `WANPPPConnection` service endpoint.
//! 3. Issues SOAP requests (`AddPortMapping`, `DeletePortMapping`,
//!    `GetExternalIPAddress`) against that endpoint.
//!
//! We delegate all of that to `igd-next` (see plan decision 10).
//! This module wraps its tokio-flavored API (`aio::tokio`) behind
//! our [`PortMapperClient`] trait and translates its typed
//! errors into the stable `PortMappingError` vocabulary.
//!
//! # Why `igd-next` over inlining
//!
//! The NAT-PMP module inlines its ~100 lines of wire format
//! because the alternative (depending on the dormant
//! `rust-natpmp` crate) offered little. UPnP is different:
//! device-description XML parsing + service-table traversal +
//! SOAP envelope assembly is ~500–1000 lines per the IGD v1/v2
//! specs, plus SSDP discovery. `igd-next` is MIT-licensed,
//! actively maintained, and already handles the quirks of
//! consumer-router UPnP implementations (non-strict XML, missing
//! namespaces, IPv4-only service URIs, etc.).
//!
//! # Stage 4b-3 scope
//!
//! - [`UpnpMapper`] — `PortMapperClient` impl. Discovers the
//!   gateway on probe, caches it, and reuses the cached gateway
//!   across install / renew / remove.
//! - Error mapping from `igd-next`'s typed errors into
//!   [`PortMappingError`].
//! - Tests: unit-level error mapping + an integration test that
//!   asserts graceful timeout against a network with no IGD
//!   responder (typical CI environment).
//!
//! Gateway discovery + local LAN IP selection are the caller's
//! responsibility. Stage 4b-4's sequencer wires them up. The
//! `UpnpMapper::new(local_ip)` constructor requires the caller
//! to supply the LAN IP the router should forward to — UPnP has
//! no way to infer it from the request envelope the way NAT-PMP
//! does.

use parking_lot::Mutex;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use async_trait::async_trait;
use igd_next::aio::tokio::Tokio;
use igd_next::aio::Gateway;
use igd_next::{PortMappingProtocol, SearchOptions};

use super::{PortMapperClient, PortMapping, PortMappingError, Protocol};

/// Per-call deadline for UPnP operations. Longer than NAT-PMP's
/// 1 s (plan decision 4) because UPnP has to do SSDP discovery
/// + SOAP request + XML parse on every call that isn't cached.
pub const UPNP_DEADLINE: Duration = Duration::from_secs(2);

/// SSDP search timeout — how long we wait for any IGD to respond.
/// Shorter than [`UPNP_DEADLINE`] so discovery failures surface
/// before the overall call deadline.
pub const UPNP_SEARCH_TIMEOUT: Duration = Duration::from_millis(1500);

/// UPnP description set on `AddPortMapping` so the operator
/// can identify the mesh's mapping in their router's admin UI.
pub const UPNP_DESCRIPTION: &str = "cyberdeck-mesh";

/// A [`PortMapperClient`] backed by `igd-next`'s tokio API.
///
/// Caches the discovered gateway between calls so renewal
/// doesn't trigger a fresh SSDP probe every 30 minutes. The
/// cache is invalidated on transport errors — a gateway reboot
/// or network change will re-trigger discovery on the next call.
pub struct UpnpMapper {
    /// LAN IP the router should forward matched traffic to.
    /// UPnP's `AddPortMapping` requires an explicit
    /// `NewInternalClient` address; unlike NAT-PMP, the
    /// protocol has no way to infer it from the request's
    /// source address.
    local_ip: IpAddr,
    /// Cached IGD gateway. Populated on first successful
    /// `probe()` / `install()`; cleared on transport errors.
    gateway: Mutex<Option<Gateway<Tokio>>>,
    /// Transport this mapper installs and removes. UDP by default.
    transport: super::MapTransport,
}

impl UpnpMapper {
    /// Construct a mapper that maps to `local_ip` on the LAN.
    /// `local_ip` should be the interface address the mesh
    /// socket bound to — not `0.0.0.0` and not a loopback.
    pub fn new(local_ip: IpAddr) -> Self {
        // The router needs a concrete LAN address to forward matched
        // traffic to; `0.0.0.0` / `::` or a loopback would produce an
        // `AddPortMapping` most IGDs reject, and the mesh would then
        // advertise a mapping that routes nowhere (code review
        // 2026-06-21, Finding A1). The production path
        // (`sequential_mapper_from_os` → `local_ipv4_for_gateway`)
        // already supplies a validated non-unspecified IPv4. The
        // `debug_assert` fails fast on misuse in dev; the
        // `tracing::warn!` below surfaces the same misuse in release
        // (where the assert is compiled out) so a mapping that routes
        // nowhere is never installed *silently* (Finding A1 follow-up).
        debug_assert!(
            !local_ip.is_unspecified() && !local_ip.is_loopback(),
            "UpnpMapper::new requires a concrete LAN IP, got {local_ip}",
        );
        if local_ip.is_unspecified() || local_ip.is_loopback() {
            tracing::warn!(
                %local_ip,
                "UpnpMapper::new given a non-routable LAN IP; the IGD will likely \
                 reject AddPortMapping and any mapping would route nowhere",
            );
        }
        Self {
            local_ip,
            gateway: Mutex::new(None),
            transport: super::MapTransport::Udp,
        }
    }

    /// Bind this mapper to `transport` (UDP by default).
    pub fn with_transport(mut self, transport: super::MapTransport) -> Self {
        self.transport = transport;
        self
    }

    fn igd_protocol(&self) -> PortMappingProtocol {
        match self.transport {
            super::MapTransport::Udp => PortMappingProtocol::UDP,
            super::MapTransport::Tcp => PortMappingProtocol::TCP,
        }
    }

    /// Read the cached gateway, if any. Lock-free fast path for
    /// renewal / remove calls that follow a successful probe.
    fn cached_gateway(&self) -> Option<Gateway<Tokio>> {
        self.gateway.lock().clone()
    }

    fn cache_gateway(&self, gw: Gateway<Tokio>) {
        *self.gateway.lock() = Some(gw);
    }

    fn invalidate_gateway(&self) {
        *self.gateway.lock() = None;
    }

    /// Discover (or re-use a cached) gateway. Bounded by
    /// [`UPNP_SEARCH_TIMEOUT`].
    async fn gateway(&self) -> Result<Gateway<Tokio>, PortMappingError> {
        if let Some(gw) = self.cached_gateway() {
            return Ok(gw);
        }
        // `SearchOptions` is `#[non_exhaustive]` (igd-next 0.18), so
        // it can't be built with a struct expression.
        let mut opts = SearchOptions::default();
        opts.timeout = Some(UPNP_SEARCH_TIMEOUT);
        let gw = igd_next::aio::tokio::search_gateway(opts)
            .await
            .map_err(search_err_to_port_mapping)?;
        self.cache_gateway(gw.clone());
        Ok(gw)
    }
}

#[async_trait]
impl PortMapperClient for UpnpMapper {
    async fn probe(&self) -> Result<(), PortMappingError> {
        // Discovery + external-IP read, bounded by the overall
        // UPNP_DEADLINE. A router that responds to SSDP but
        // fails the XML fetch would time out here and the
        // mapper falls through to Unavailable.
        match tokio::time::timeout(UPNP_DEADLINE, async {
            let gw = self.gateway().await?;
            // `get_external_ip` is the minimal "is this gateway
            // actually serving UPnP?" check. A gateway returning
            // a bad XML response here would have failed the
            // `search_gateway` step already.
            gw.get_external_ip()
                .await
                .map_err(|_| PortMappingError::Transport("get_external_ip failed".into()))
        })
        .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => {
                self.invalidate_gateway();
                Err(e)
            }
            Err(_) => {
                self.invalidate_gateway();
                Err(PortMappingError::Timeout)
            }
        }
    }

    async fn install(
        &self,
        internal_port: u16,
        ttl: Duration,
    ) -> Result<PortMapping, PortMappingError> {
        let lease = ttl.as_secs().min(u32::MAX as u64) as u32;
        let result = tokio::time::timeout(UPNP_DEADLINE, async {
            let gw = self.gateway().await?;
            let local = SocketAddr::new(self.local_ip, internal_port);
            // Re-read the WAN IP on every install / renew rather than
            // caching it from `probe`: a CGNAT or dynamic-IP gateway
            // can change its external address between calls, and the
            // mapping we publish must carry the *current* one. Cost is
            // one extra SOAP round-trip, bounded by `UPNP_DEADLINE`
            // (code review 2026-06-21, Finding A3 — intentional, not
            // an oversight).
            let external_ip = gw
                .get_external_ip()
                .await
                .map_err(|_| PortMappingError::Transport("get_external_ip failed".into()))?;
            // Previously called `add_port`, which assumes the
            // requested external port equals the internal port. Some
            // IGD implementations silently re-map `NewExternalPort`
            // to a free port and return success — the returned
            // `PortMapping` then carried the wrong external port and
            // the mesh advertised an unreachable address.
            // `add_any_port` returns the actually-mapped external
            // port, which we record in the `PortMapping`.
            let actual_external_port = gw
                .add_any_port(self.igd_protocol(), local, lease, UPNP_DESCRIPTION)
                .await
                .map_err(add_any_port_err_to_port_mapping)?;
            Ok::<_, PortMappingError>(PortMapping {
                external: SocketAddr::new(external_ip, actual_external_port),
                internal_port,
                ttl: Duration::from_secs(lease as u64),
                protocol: Protocol::Upnp,
            })
        })
        .await;

        match result {
            Ok(Ok(mapping)) => Ok(mapping),
            Ok(Err(e)) => {
                self.invalidate_gateway();
                Err(e)
            }
            Err(_) => {
                self.invalidate_gateway();
                Err(PortMappingError::Timeout)
            }
        }
    }

    async fn renew(&self, mapping: &PortMapping) -> Result<PortMapping, PortMappingError> {
        // IGD's `AddPortMapping` is idempotent as refresh:
        // re-issuing with the same internal/external port
        // refreshes the lease. No separate renewal verb.
        //
        // The refresh must name the external port we already hold.
        // Renewing through `install` called `add_any_port`, which
        // asks for a fresh random port on every call, so each renewal
        // created another mapping and the advertised one lapsed at
        // its TTL (NAT-01).
        let lease = mapping.ttl.as_secs().min(u32::MAX as u64) as u32;
        let external_port = mapping.external.port();
        let refreshed = tokio::time::timeout(UPNP_DEADLINE, async {
            let gw = self.gateway().await?;
            let local = SocketAddr::new(self.local_ip, mapping.internal_port);
            // Re-read the WAN IP, as `install` does (Finding A3).
            let external_ip = gw
                .get_external_ip()
                .await
                .map_err(|_| PortMappingError::Transport("get_external_ip failed".into()))?;
            match gw
                .add_port(
                    self.igd_protocol(),
                    external_port,
                    local,
                    lease,
                    UPNP_DESCRIPTION,
                )
                .await
            {
                Ok(()) => Ok::<_, PortMappingError>(Some(PortMapping {
                    external: SocketAddr::new(external_ip, external_port),
                    internal_port: mapping.internal_port,
                    ttl: Duration::from_secs(lease as u64),
                    protocol: Protocol::Upnp,
                })),
                // The port is now held by another client: ours lapsed
                // and was reassigned. Nothing of ours is left to clean
                // up there, so fall back to a fresh allocation below.
                Err(igd_next::AddPortError::PortInUse) => Ok(None),
                Err(e) => Err(add_port_err_to_port_mapping(e)),
            }
        })
        .await;

        match refreshed {
            Ok(Ok(Some(mapping))) => Ok(mapping),
            Ok(Ok(None)) => self.install(mapping.internal_port, mapping.ttl).await,
            Ok(Err(e)) => {
                self.invalidate_gateway();
                Err(e)
            }
            Err(_) => {
                self.invalidate_gateway();
                Err(PortMappingError::Timeout)
            }
        }
    }

    async fn remove(&self, mapping: &PortMapping) {
        // Best-effort: we hold the same deadline but don't
        // surface errors. The router cleans up on TTL expiry
        // if this fails (plan decision 12).
        let _ = tokio::time::timeout(UPNP_DEADLINE, async {
            let gw = self.gateway().await?;
            gw.remove_port(self.igd_protocol(), mapping.external.port())
                .await
                .map_err(|_| PortMappingError::Transport("remove_port failed".into()))?;
            Ok::<_, PortMappingError>(())
        })
        .await;
    }
}

/// Map `igd-next::SearchError` into our stable vocabulary.
/// `NoResponseWithinTimeout` is the no-UPnP-on-this-network case
/// and maps to `Unavailable` so the stage-4b-4 sequencer can
/// fall through cleanly.
fn search_err_to_port_mapping(err: igd_next::SearchError) -> PortMappingError {
    use igd_next::SearchError;
    match err {
        SearchError::NoResponseWithinTimeout => PortMappingError::Unavailable,
        SearchError::InvalidResponse => PortMappingError::Transport("invalid IGD response".into()),
        SearchError::XmlError(e) => PortMappingError::Transport(format!("IGD XML parse: {e}")),
        SearchError::Utf8Error(e) => PortMappingError::Transport(format!("IGD UTF-8: {e}")),
        SearchError::IoError(e) => PortMappingError::Transport(format!("IGD I/O: {e}")),
        other => PortMappingError::Transport(other.to_string()),
    }
}

/// Mapper for `igd-next::AddPortError`, the fixed-port refresh that
/// renewal issues (NAT-01). Initial allocation uses `add_any_port`
/// (→ [`add_any_port_err_to_port_mapping`]).
fn add_port_err_to_port_mapping(err: igd_next::AddPortError) -> PortMappingError {
    use igd_next::AddPortError;
    match err {
        AddPortError::PortInUse => PortMappingError::Refused("port-in-use".into()),
        AddPortError::SamePortValuesRequired => {
            PortMappingError::Refused("same-port-required".into())
        }
        AddPortError::OnlyPermanentLeasesSupported => {
            PortMappingError::Refused("only-permanent-leases-supported".into())
        }
        AddPortError::DescriptionTooLong => {
            PortMappingError::Transport("description too long".into())
        }
        AddPortError::ExternalPortZeroInvalid | AddPortError::InternalPortZeroInvalid => {
            PortMappingError::Transport("zero port invalid".into())
        }
        AddPortError::RequestError(e) => PortMappingError::Transport(format!("IGD request: {e}")),
        AddPortError::ActionNotAuthorized => {
            PortMappingError::Refused("action-not-authorized".into())
        }
    }
}

/// Mapper for `AddAnyPortError`. `ExternalPortInUse` /
/// `NoPortsAvailable` / `OnlyPermanentLeasesSupported` are
/// router-policy refusals; other variants are transport.
fn add_any_port_err_to_port_mapping(err: igd_next::AddAnyPortError) -> PortMappingError {
    use igd_next::AddAnyPortError;
    match err {
        AddAnyPortError::ExternalPortInUse => {
            PortMappingError::Refused("external-port-in-use".into())
        }
        AddAnyPortError::NoPortsAvailable => PortMappingError::Refused("no-ports-available".into()),
        AddAnyPortError::OnlyPermanentLeasesSupported => {
            PortMappingError::Refused("only-permanent-leases-supported".into())
        }
        AddAnyPortError::DescriptionTooLong => {
            PortMappingError::Transport("description too long".into())
        }
        AddAnyPortError::InternalPortZeroInvalid => {
            PortMappingError::Transport("zero port invalid".into())
        }
        AddAnyPortError::RequestError(e) => {
            PortMappingError::Transport(format!("IGD request: {e}"))
        }
        AddAnyPortError::ActionNotAuthorized => {
            PortMappingError::Refused("action-not-authorized".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use igd_next::AddPortError;
    use std::sync::Arc;

    #[test]
    fn error_mapping_no_response_is_unavailable() {
        let mapped = search_err_to_port_mapping(igd_next::SearchError::NoResponseWithinTimeout);
        assert!(matches!(mapped, PortMappingError::Unavailable));
    }

    #[test]
    fn error_mapping_port_in_use_is_refused() {
        let mapped = add_port_err_to_port_mapping(AddPortError::PortInUse);
        match mapped {
            PortMappingError::Refused(msg) => assert_eq!(msg, "port-in-use"),
            other => panic!("expected Refused(port-in-use), got {other:?}"),
        }
    }

    #[test]
    fn error_mapping_action_not_authorized_is_refused() {
        let mapped = add_port_err_to_port_mapping(AddPortError::ActionNotAuthorized);
        match mapped {
            PortMappingError::Refused(msg) => assert_eq!(msg, "action-not-authorized"),
            other => panic!("expected Refused(action-not-authorized), got {other:?}"),
        }
    }

    #[test]
    fn error_mapping_zero_port_is_transport() {
        let mapped = add_port_err_to_port_mapping(AddPortError::ExternalPortZeroInvalid);
        assert!(matches!(mapped, PortMappingError::Transport(_)));
    }

    #[test]
    fn constructor_caches_no_gateway_initially() {
        let mapper = UpnpMapper::new("10.0.0.1".parse().unwrap());
        assert!(mapper.cached_gateway().is_none());
    }

    /// Finding A1: `UpnpMapper::new` debug-asserts a concrete LAN IP.
    /// An unspecified (`0.0.0.0`) address would map to nowhere. Gated
    /// on `debug_assertions` since the check (and thus the panic) is
    /// compiled out of release builds.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "concrete LAN IP")]
    fn new_rejects_unspecified_local_ip_in_debug() {
        let _ = UpnpMapper::new("0.0.0.0".parse().unwrap());
    }

    /// Integration-style: SSDP search against a network with no
    /// IGD responder (the typical CI environment) should fail
    /// with `Unavailable` within the search-timeout budget.
    /// Not `Timeout` — `igd-next` returns `NoResponseWithinTimeout`
    /// which we map to `Unavailable` so the sequencer falls
    /// through cleanly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn probe_on_no_router_returns_unavailable() {
        // NB: this runs against whatever the host OS says is the
        // default multicast interface. In a sandbox where the
        // SSDP port is unreachable, the search will fail fast
        // with an IoError; in a normal CI network where SSDP
        // goes out but no router responds, the search returns
        // NoResponseWithinTimeout. Both map to errors we accept
        // here — the property we care about is "doesn't hang
        // beyond the deadline + doesn't panic."
        //
        // A concrete (non-loopback) LAN IP — `local_ip` is irrelevant
        // to the SSDP-search path this exercises, but `UpnpMapper::new`
        // now debug-asserts a routable address (Finding A1), so a
        // loopback would (correctly) panic.
        let mapper = UpnpMapper::new("10.0.0.1".parse().unwrap());
        let start = tokio::time::Instant::now();
        let res = mapper.probe().await;
        let elapsed = start.elapsed();

        assert!(res.is_err(), "probe should fail in a no-IGD env");
        // Either Unavailable (NoResponseWithinTimeout) or
        // Transport (IoError) or Timeout (deadline fired first)
        // are all acceptable — the test asserts structural
        // behaviour, not the specific variant.
        //
        // Deadline upper bound: UPNP_DEADLINE (2 s) plus
        // scheduler jitter. Allow up to 3 s.
        assert!(
            elapsed < Duration::from_secs(3),
            "probe should respect deadline; took {elapsed:?}",
        );
    }

    // ---- live SOAP round-trips against a mock IGD ----

    const MOCK_SERVICE: &str = "urn:schemas-upnp-org:service:WANIPConnection:1";

    /// What the mock IGD saw: `(action, body)` per request.
    type SeenRequests = Arc<parking_lot::Mutex<Vec<(String, String)>>>;

    fn soap_envelope(inner: &str) -> String {
        format!(
            "<?xml version=\"1.0\"?><s:Envelope \
             xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body>{inner}\
             </s:Body></s:Envelope>"
        )
    }

    fn xml_field(body: &str, name: &str) -> Option<String> {
        let open = format!("<{name}>");
        let start = body.find(&open)? + open.len();
        let end = body[start..].find(&format!("</{name}>"))? + start;
        Some(body[start..end].to_string())
    }

    /// A minimal IGD control endpoint. `AddAnyPortMapping` behaves
    /// like a real gateway serving `igd-next`'s random request: it
    /// grants a DIFFERENT port each call. `AddPortMapping` grants the
    /// requested port unless it is in `taken`.
    async fn spawn_mock_igd(
        taken: Vec<u16>,
    ) -> (Gateway<Tokio>, SeenRequests, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: SeenRequests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen_srv = Arc::clone(&seen);
        let next_any = Arc::new(std::sync::atomic::AtomicU16::new(40_000));
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut conn, _)) = listener.accept().await else {
                    return;
                };
                let seen = Arc::clone(&seen_srv);
                let next_any = Arc::clone(&next_any);
                let taken = taken.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let (head_end, content_len) = loop {
                        let n = conn.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&buf[..pos]).to_lowercase();
                            let len = head
                                .lines()
                                .find_map(|l| l.strip_prefix("content-length:"))
                                .and_then(|v| v.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            break (pos + 4, len);
                        }
                    };
                    while buf.len() < head_end + content_len {
                        let n = conn.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                    let action = head
                        .lines()
                        .find(|l| l.to_lowercase().starts_with("soapaction:"))
                        .and_then(|l| l.rsplit('#').next())
                        .map(|a| a.trim().trim_matches('"').to_string())
                        .unwrap_or_default();
                    seen.lock().push((action.clone(), body.clone()));
                    let inner = match action.as_str() {
                        "GetExternalIPAddress" => format!(
                            "<u:GetExternalIPAddressResponse xmlns:u=\"{MOCK_SERVICE}\">\
                             <NewExternalIPAddress>198.51.100.4</NewExternalIPAddress>\
                             </u:GetExternalIPAddressResponse>"
                        ),
                        "AddAnyPortMapping" => {
                            let port = next_any.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            format!(
                                "<u:AddAnyPortMappingResponse xmlns:u=\"{MOCK_SERVICE}\">\
                                 <NewReservedPort>{port}</NewReservedPort>\
                                 </u:AddAnyPortMappingResponse>"
                            )
                        }
                        "AddPortMapping" => {
                            let port = xml_field(&body, "NewExternalPort")
                                .and_then(|p| p.parse::<u16>().ok())
                                .unwrap_or(0);
                            if taken.contains(&port) {
                                "<s:Fault><detail><UPnPError><errorCode>718</errorCode>\
                                 <errorDescription>ConflictInMappingEntry</errorDescription>\
                                 </UPnPError></detail></s:Fault>"
                                    .to_string()
                            } else {
                                format!(
                                    "<u:AddPortMappingResponse xmlns:u=\"{MOCK_SERVICE}\">\
                                     </u:AddPortMappingResponse>"
                                )
                            }
                        }
                        "DeletePortMapping" => format!(
                            "<u:DeletePortMappingResponse xmlns:u=\"{MOCK_SERVICE}\">\
                             </u:DeletePortMappingResponse>"
                        ),
                        _ => String::new(),
                    };
                    let reply = soap_envelope(&inner);
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/xml\r\nContent-Length: {}\r\n\
                         Connection: close\r\n\r\n{reply}",
                        reply.len()
                    );
                    let _ = conn.write_all(response.as_bytes()).await;
                    let _ = conn.shutdown().await;
                });
            }
        });
        let schema = |args: &[&str]| args.iter().map(|a| a.to_string()).collect::<Vec<_>>();
        let mapping_args = [
            "NewRemoteHost",
            "NewExternalPort",
            "NewProtocol",
            "NewInternalPort",
            "NewInternalClient",
            "NewEnabled",
            "NewPortMappingDescription",
            "NewLeaseDuration",
        ];
        let mut control_schema = std::collections::HashMap::new();
        control_schema.insert("AddAnyPortMapping".to_string(), schema(&mapping_args));
        control_schema.insert("AddPortMapping".to_string(), schema(&mapping_args));
        control_schema.insert(
            "DeletePortMapping".to_string(),
            schema(&["NewRemoteHost", "NewExternalPort", "NewProtocol"]),
        );
        let gw = Gateway {
            addr,
            root_url: "/".into(),
            control_url: "/ctl".into(),
            control_schema_url: "/scpd.xml".into(),
            control_schema,
            service_type: MOCK_SERVICE.into(),
            provider: Tokio,
        };
        (gw, seen, handle)
    }

    /// NAT-01: renewal went through `install`, i.e. `add_any_port`,
    /// which requests a fresh random external port, so every renewal
    /// created another mapping and the advertised one lapsed. Renewal
    /// now refreshes the port it already holds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn renew_refreshes_the_held_external_port() {
        let (gw, seen, srv) = spawn_mock_igd(Vec::new()).await;
        let mapper = UpnpMapper::new("10.0.0.5".parse().unwrap());
        mapper.cache_gateway(gw);

        let mapping = mapper
            .install(9001, Duration::from_secs(3600))
            .await
            .unwrap();
        let renewed = mapper.renew(&mapping).await.unwrap();
        assert_eq!(
            renewed.external, mapping.external,
            "renewal must keep the advertised external port",
        );

        let seen = seen.lock().clone();
        let any_calls = seen
            .iter()
            .filter(|(a, _)| a == "AddAnyPortMapping")
            .count();
        assert_eq!(any_calls, 1, "only the install allocates a port: {seen:?}");
        let refresh = seen
            .iter()
            .find(|(a, _)| a == "AddPortMapping")
            .expect("renewal refreshes with AddPortMapping");
        assert_eq!(
            xml_field(&refresh.1, "NewExternalPort").as_deref(),
            Some(mapping.external.port().to_string().as_str()),
        );
        srv.abort();
    }

    /// NAT-01 fallback: if the held port now belongs to another
    /// client (our lease lapsed and was reassigned), renewal takes a
    /// fresh port rather than failing, and leaves the other client's
    /// mapping alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn renew_reallocates_when_the_held_port_was_reassigned() {
        let (gw, seen, srv) = spawn_mock_igd(vec![40_000]).await;
        let mapper = UpnpMapper::new("10.0.0.5".parse().unwrap());
        mapper.cache_gateway(gw);

        let mapping = mapper
            .install(9001, Duration::from_secs(3600))
            .await
            .unwrap();
        assert_eq!(mapping.external.port(), 40_000);
        let renewed = mapper.renew(&mapping).await.unwrap();
        assert_ne!(renewed.external.port(), 40_000);
        assert!(
            !seen.lock().iter().any(|(a, _)| a == "DeletePortMapping"),
            "a reassigned port is not ours to delete",
        );
        srv.abort();
    }
}
