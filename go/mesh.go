// Package net — encrypted-UDP mesh transport + per-peer streams +
// channels (distributed pub/sub).
//
// Compiled into the Rust cdylib when the core is built with
// `--features net`. Mirrors the Rust SDK's `Mesh` type rather than
// the full core `MeshNode` surface — just the common path needed by
// apps: handshake, per-peer streams with backpressure, channels,
// shard receive.

package net

/*
#include "net.h"
#include <stdlib.h>
#include <string.h>
*/
import "C"

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"unsafe"
)

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

var (
	ErrMeshInit      = errors.New("mesh init failed")
	ErrMeshHandshake = errors.New("mesh handshake failed")
	ErrBackpressure  = errors.New("stream backpressure")
	ErrNotConnected  = errors.New("stream not connected")
	ErrMeshTransport = errors.New("mesh transport error")
	ErrChannel       = errors.New("channel error")
	ErrChannelAuth   = errors.New("channel: unauthorized")
	// A stream handle names a session incarnation the peer no longer
	// has (NET_ERR_MESH_SESSION_SUPERSEDED, -117). Distinct from
	// ErrNotConnected: the peer IS connected and the stream id may
	// well be open on its successor session, which this handle does
	// not own. Terminal for the handle — re-open; retrying the same
	// handle can never succeed, which is why `SendWithRetry` and
	// `SendBlocking` propagate it immediately instead of absorbing
	// it like ErrBackpressure.
	ErrSessionSuperseded = errors.New("stream session superseded")
	// ErrStreamOccupied: the stream already has a receiver
	// (NET_ERR_MESH_STREAM_OCCUPIED, -109) — one StreamInbox per
	// stream id per node. Close the first to open another.
	ErrStreamOccupied = errors.New("stream already has a receiver")

	// One payload in the batch is larger than what the stream can
	// carry to its peer (NET_ERR_MESH_EVENT_TOO_LARGE, -118).
	// Nothing was sent: the refusal happens inside `send_on_stream`
	// before the peer is even resolved, so it takes precedence over
	// ErrNotConnected.
	//
	// Not a transport fault and not retryable — no receive path
	// accepts an over-cap packet, so `SendWithRetry` and
	// `SendBlocking` propagate it immediately. The payload has to be
	// split by the application.
	//
	// The send methods return an *EventTooLargeError wrapping this
	// sentinel, so `errors.Is(err, net.ErrEventTooLarge)` matches and
	// `errors.As(err, &e)` reads e.Size / e.Limit — the refused
	// event's length and the limit that applied, both carried out of
	// the core by the send call rather than reconstructed here.
	// Reached through a non-send path (an FFI entry point with no
	// attribution out-params), the bare sentinel is returned.
	ErrEventTooLarge = errors.New("stream event too large")

	// ErrStartRefused: Start started nothing (NET_ERR_MESH_START_REFUSED,
	// -129) because an Accept was still mid-handshake. The node stays
	// stopped: it would send but never receive. Retry Start once the
	// Accept returns.
	ErrStartRefused = errors.New("mesh start refused: an accept is in flight")

	// NAT traversal errors. One sentinel per `TraversalError`
	// variant so callers can `errors.Is(err, net.ErrTraversalPunchFailed)`.
	// Framing (plan §5): every one of these represents a missed
	// *optimization*, not a connectivity failure — the routed-
	// handshake path is always available regardless of NAT shape.
	ErrTraversalReflexTimeout      = errors.New("traversal: reflex-timeout")
	ErrTraversalPeerNotReachable   = errors.New("traversal: peer-not-reachable")
	ErrTraversalTransport          = errors.New("traversal: transport")
	ErrTraversalRendezvousNoRelay  = errors.New("traversal: rendezvous-no-relay")
	ErrTraversalRendezvousRejected = errors.New("traversal: rendezvous-rejected")
	ErrTraversalPunchFailed        = errors.New("traversal: punch-failed")
	ErrTraversalPortMapUnavailable = errors.New("traversal: port-map-unavailable")
	ErrTraversalUnsupported        = errors.New("traversal: unsupported")
)

func meshErrorFromCode(code C.int) error {
	switch code {
	case 0:
		return nil
	case -1:
		return ErrNullPointer
	case -2:
		return ErrInvalidUTF8
	case -3:
		return ErrInvalidJSON
	case -109:
		return ErrStreamOccupied
	case -110:
		return ErrMeshInit
	case -111:
		return ErrMeshHandshake
	case -112:
		return ErrBackpressure
	case -113:
		return ErrNotConnected
	case -114:
		return ErrMeshTransport
	case -115:
		return ErrChannel
	case -116:
		return ErrChannelAuth
	case -117:
		return ErrSessionSuperseded
	case netErrMeshEventTooLarge:
		return ErrEventTooLarge
	case netErrMeshStartRefused:
		return ErrStartRefused
	case -130:
		return ErrTraversalReflexTimeout
	case -131:
		return ErrTraversalPeerNotReachable
	case -132:
		return ErrTraversalTransport
	case -133:
		return ErrTraversalRendezvousNoRelay
	case -134:
		return ErrTraversalRendezvousRejected
	case -135:
		return ErrTraversalPunchFailed
	case -136:
		return ErrTraversalPortMapUnavailable
	case -137:
		return ErrTraversalUnsupported
	default:
		return fmt.Errorf("mesh unknown error (code %d)", code)
	}
}

// netErrMeshEventTooLarge is NET_ERR_MESH_EVENT_TOO_LARGE read from
// `go/net.h` — the header cgo actually compiles against, not a
// transcribed literal. Every other arm above is a literal for
// historical reasons; this one is bound to the header so a renumbered
// enum is a compile-time mismatch here rather than a silent
// "mesh unknown error (code -118)" at runtime, which is exactly how
// the gap this const closes went unnoticed.
// `TestEventTooLargeHeaderParity` pins its value.
const netErrMeshEventTooLarge = C.NET_ERR_MESH_EVENT_TOO_LARGE

// netErrMeshStartRefused is NET_ERR_MESH_START_REFUSED, bound to the
// header for the same reason as netErrMeshEventTooLarge.
const netErrMeshStartRefused = C.NET_ERR_MESH_START_REFUSED

// MaxEventSize reports the largest single event ONE Net packet can
// carry, in bytes — `MAX_PAYLOAD_SIZE` minus the event frame's
// 4-byte length prefix, read from the linked cdylib rather than
// duplicated here.
//
// This is the bound a peer that does not reassemble fragments is
// held to, which is every UDP peer and every RTC peer that has not
// advertised fragment reassembly. It is therefore the limit MOST
// ErrEventTooLarge refusals are measured against — but not every
// one: a peer that does reassemble is held to the eight-packet
// fragmentation ceiling instead. Read the limit that actually
// applied from `EventTooLargeError.Limit`, which carries what the
// core attributed; this accessor is for sizing a payload *before*
// sending, when there is no refusal to read.
//
// Constant for the life of the loaded library, so it is safe to
// query once and cache. It is not an admission check, and nothing
// in the Go layer refuses a payload — the refusal lives in
// `send_on_stream`.
func MaxEventSize() int {
	return int(C.net_mesh_max_event_size())
}

// sendErrorFromCode maps a send return code to a Go error, promoting
// NET_ERR_MESH_EVENT_TOO_LARGE to the typed *EventTooLargeError.
//
// `size` and `limit` are the send call's out-params, which the
// cdylib writes only for that code. They are the core's own
// attribution, copied out verbatim — nothing here derives them.
//
// It used to derive them, and both halves were wrong. `limit` came
// from `MaxEventSize()`, so a refusal measured against the 64,832
// fragmentation ceiling was reported as 8,104; `size` came from a
// first-match scan of the caller's own slice, so a batch refused
// for its SECOND event was attributed to its first. Neither fact is
// recoverable from this side of the boundary: the limit is a
// property of the resolved peer and the offending element is the
// core's choice, so the numbers have to travel with the refusal.
func sendErrorFromCode(code C.int, size, limit C.size_t) error {
	if code != netErrMeshEventTooLarge {
		return meshErrorFromCode(code)
	}
	return &EventTooLargeError{Size: int(size), Limit: int(limit)}
}

// EventTooLargeError is the typed form of ErrEventTooLarge returned
// by the send methods. It carries the two numbers a bare C `int`
// cannot: the refused event's length and the limit that applied to
// it.
//
// `errors.Is(err, net.ErrEventTooLarge)` matches it;
// `errors.As(err, &e)` reads the numbers.
type EventTooLargeError struct {
	// Size is the length in bytes of the event the core refused.
	// For a batch that is whichever element it refused, which is
	// not necessarily the first one above MaxEventSize().
	Size int
	// Limit is the bound that applied to THIS refusal, in bytes.
	// MaxEventSize() for a peer that does not reassemble fragments;
	// the eight-packet fragmentation ceiling for one that does.
	Limit int
}

func (e *EventTooLargeError) Error() string {
	return fmt.Sprintf(
		"stream event too large: %d bytes exceeds the %d-byte per-event "+
			"limit for this peer; nothing was sent — split the payload "+
			"at the application layer",
		e.Size, e.Limit,
	)
}

// Unwrap exposes the sentinel so `errors.Is(err, ErrEventTooLarge)`
// succeeds without callers knowing the concrete type.
func (e *EventTooLargeError) Unwrap() error { return ErrEventTooLarge }

// ---------------------------------------------------------------------------
// Config types
// ---------------------------------------------------------------------------

// ProtectedCallLimits is MeshConfig.ProtectedCallLimits. A zero field keeps
// its default. A call holds its slot until its handler returns.
type ProtectedCallLimits struct {
	MaxActiveNode      uint64 `json:"max_active_node,omitempty"`       // default 4096
	MaxActivePerCaller uint64 `json:"max_active_per_caller,omitempty"` // default 256
	MaxActivePerOrg    uint64 `json:"max_active_per_org,omitempty"`    // default 512
}

// AdmissionReplayLimits is MeshConfig.AdmissionReplay. The guard remembers
// each call for about 330 s, so a cap of N admits about N / 330 calls a
// second, sustained. A zero or nil field keeps its default, and NewMeshNode
// refuses an inconsistent set.
type AdmissionReplayLimits struct {
	MaxEntries uint64 `json:"max_entries,omitempty"`
	// MaxEntriesPerCaller must be below MaxEntries.
	MaxEntriesPerCaller uint64 `json:"max_entries_per_caller,omitempty"`
	// OwnerReservedEntries is room only this node's own organization may
	// use. A pointer because 0 (no reserve) differs from the default.
	OwnerReservedEntries     *uint64 `json:"owner_reserved_entries,omitempty"`
	MaxEntriesPerExternalOrg uint64  `json:"max_entries_per_external_org,omitempty"`
	// FairShareFromPercent is how full the guard must be before the
	// per-caller and per-organization limits apply. A pointer because 0
	// (always) differs from the default.
	FairShareFromPercent *uint8 `json:"fair_share_from_percent,omitempty"`
}

// MeshConfig configures a new mesh node.
type MeshConfig struct {
	BindAddr string `json:"bind_addr"`
	// Hex-encoded 32-byte pre-shared key.
	PskHex string `json:"psk_hex"`
	// HeartbeatMs / SessionTimeoutMs: 0 means "use the default" (5 s /
	// 30 s) — a Go zero value cannot say "unset", so it is omitted from
	// the config. There is no way to request a zero interval, which every
	// other binding now refuses at node construction anyway (a zero
	// heartbeat busy-loops; a zero session timeout expires every session).
	HeartbeatMs      uint64 `json:"heartbeat_ms,omitempty"`
	SessionTimeoutMs uint64 `json:"session_timeout_ms,omitempty"`
	NumShards        uint16 `json:"num_shards,omitempty"`

	// CapabilityGCIntervalMs controls how often the local capability
	// index evicts stale announcements. Leave zero for the core
	// default.
	CapabilityGCIntervalMs uint64 `json:"capability_gc_interval_ms,omitempty"`
	// RequireSignedCapabilities rejects unsigned announcements when
	// true. Leave nil for the core default, which is true (reject
	// unsigned). A pointer for the same reason as AutoDirectUpgrade: a
	// plain bool with omitempty could never send false, so a Go node
	// could not accept legacy unsigned peers the way Node and Python can
	// (SDK audit 2026-10-11).
	RequireSignedCapabilities *bool `json:"require_signed_capabilities,omitempty"`
	// CapabilityParts announces this node's capabilities as signed entry
	// parts (capability parts, slice 6), so a set larger than one packet
	// can be published. Leave nil for the core default (on since the
	// transition release; false restores the one-packet announcement). A
	// pointer so false can be sent explicitly.
	CapabilityParts *bool `json:"capability_parts,omitempty"`

	// PeerStore is a file in which the node records the peers it dials, to
	// keep them attached (KeepAttached) and to redial them when a node starts
	// on the same file again. It holds node ids, public keys and addresses.
	// Register handlers before Start, so a restarted node never advertises
	// itself before it can serve. Empty means none.
	PeerStore string `json:"peer_store,omitempty"`

	// InboundQueueBytes is the most event bytes held for the receive calls.
	// Past it, a reliable event waits with its sender, which sends it again,
	// and a fire-and-forget one is dropped. Zero keeps the default, 64 MiB.
	InboundQueueBytes uint64 `json:"inbound_queue_bytes,omitempty"`
	// IslandVoters are the ids of the nodes that vote on exclusive island
	// claims (ClaimIslandExclusive). Empty means that the host of an island
	// decides alone, which needs no setting, and that a claim ends when the
	// host restarts. With an odd number of voters, say three, a claim
	// survives the loss of the smaller half.
	//
	// It has to be the same on every node of the mesh: two nodes with
	// different voters can both win one island. To change it, add or remove
	// one voter on every node, and wait 30 seconds before the next. Every
	// claimant has to be connected to the voters.
	IslandVoters []uint64 `json:"island_voters,omitempty"`
	// ProtectedCallLimits sets how many protected (org-admitted) calls to
	// this node may be active at once. Nil keeps the defaults.
	ProtectedCallLimits *ProtectedCallLimits `json:"protected_call_limits,omitempty"`
	// AdmissionReplay sizes the replay guard those calls pass through. Nil
	// keeps the defaults.
	AdmissionReplay *AdmissionReplayLimits `json:"admission_replay,omitempty"`

	// SubnetExports is this provider's named-export map (SSDK §3.3): the
	// provider-local labels ServeSubnetExported resolves against. A name is
	// never announced and never accepted from a caller.
	//
	// Serialized to the constructor (review-10 P1-6): Rust resolves and
	// freezes the checked map on the node, and ServeSubnetExported passes the
	// NAME through. Go keeps no copy — a second map on this side meant name
	// resolution happened outside Rust at the one boundary with no wrapper to
	// own it. Empty and duplicate labels are refused before the node exists.
	SubnetExports []SubnetNamedExport `json:"subnet_exports,omitempty"`

	// SubnetAuthorities are this node's subnet AUTHORITY trust anchors —
	// which authorities it will accept protected subnet assertions from
	// (review-10 P1-7). Distinct from Subnet / SubnetPolicy below, which are
	// unauthenticated routing state.
	//
	// An empty or nil list means every protected subnet assertion fails
	// closed. Duplicate authorities, empty root sets, duplicate roots, and
	// zero lifetimes are refused by Rust before the node exists.
	//
	// A node that must act as a subnet GATEWAY needs these; without them it
	// can still CALL exported services, but cannot serve behind a protected
	// boundary.
	SubnetAuthorities []SubnetAuthorityConfig `json:"subnet_authorities,omitempty"`

	// SubnetAttachment is this node's own SECURITY attachment point — the
	// local topology coordinate credentials are checked against, as 0–4
	// levels each 0–255. Distinct from Subnet; omitting it preserves the
	// core compatibility fallback, which protected deployments should not
	// rely on.
	//
	// `[]uint32` for the same reason as Subnet above and SubnetPath.Levels:
	// encoding/json emits `[]uint8` as base64, which the constructor rejects.
	SubnetAttachment []uint32 `json:"subnet_attachment,omitempty"`

	// SubnetControlChannel treats an ordinary configured channel as a subnet
	// control-fact ARRIVAL path. Confers no authority — facts verify by
	// signature regardless of how they arrive.
	SubnetControlChannel string `json:"subnet_control_channel,omitempty"`

	// Subnet constrains the node to a hierarchical subnet (1–4 bytes
	// each 0–255). Empty / nil means `SubnetId::GLOBAL`.
	Subnet []uint32 `json:"subnet,omitempty"`
	// SubnetPolicy derives a subnet from capability tags at runtime
	// (alternative / complement to `Subnet`). See
	// `docs/SDK_SECURITY_SURFACE_PLAN.md`.
	SubnetPolicy *SubnetPolicy `json:"subnet_policy,omitempty"`

	// IdentitySeedHex reproduces a mesh keypair from a 32-byte seed
	// (64 hex chars). Matches `IdentityFromSeed(sameSeed)` so tokens
	// issued to that identity's `EntityID` work for this mesh.
	// A seeded mesh also derives its Noise static key from the seed
	// (unless NoiseStaticKeyHex is set), so its rendezvous address
	// survives a restart.
	IdentitySeedHex string `json:"identity_seed_hex,omitempty"`

	// NoiseStaticKeyHex is a 32-byte Noise (X25519) static private key
	// (64 hex chars) the caller stores. It keeps the node's public key
	// stable across restarts independently of the identity. Unset:
	// derived from IdentitySeedHex, or fresh per process with no seed.
	NoiseStaticKeyHex string `json:"noise_static_key_hex,omitempty"`

	// EnableSensing turns the capability-sensing plane on (it ships dark).
	// Required for WatchSensing and ProvideReadiness.
	EnableSensing bool `json:"enable_sensing,omitempty"`

	// SensingIncarnationPath is the file holding this node's sensing boot
	// counter. NewMeshNode reads, increments and durably persists it (through
	// Rust) BEFORE the node exists and passes the result as
	// SensingIncarnation. Required, with IdentitySeedHex, for
	// ProvideReadiness. Keep it beside the identity material.
	SensingIncarnationPath string `json:"-"`

	// SensingIncarnation is this boot's already-persisted incarnation.
	// Leave it zero and set SensingIncarnationPath instead; set it directly
	// only with a value SensingNextIncarnation returned.
	SensingIncarnation uint64 `json:"sensing_incarnation,omitempty"`

	// ReflexOverride pins this mesh's publicly-advertised reflex
	// to the supplied external "ip:port". Classification is
	// skipped; the node starts in nat:open and advertises this
	// address on capability announcements.
	//
	// Use for port-forwarded servers (operator knows the external
	// address) or stage-4 UPnP / NAT-PMP integration. This is
	// optimization, not correctness — nodes without an override
	// still reach every peer via the routed-handshake path.
	//
	// Silently ignored when the Rust cdylib was built without
	// `--features nat-traversal`.
	ReflexOverride string `json:"reflex_override,omitempty"`

	// TryPortMapping opts into opportunistic UPnP / NAT-PMP / PCP
	// port mapping at startup. When true, the mesh spawns a
	// port-mapping task that probes the operator's router,
	// installs a mapping on success, pins the reflex to the
	// mapped external, and renews every 30 min.
	//
	// Optimization, not correctness — a router that doesn't
	// speak UPnP / NAT-PMP just falls through to the classifier
	// path. Silently ignored when the Rust cdylib was built
	// without `--features port-mapping`.
	TryPortMapping bool `json:"try_port_mapping,omitempty"`

	// AutoDirectUpgrade enables the background direct-path
	// upgrade: once a session to a peer is established via a
	// relay, the mesh opportunistically re-handshakes over a
	// direct path and migrates the session, cutting relay hops
	// out of the data plane. The swap is guarded by a migration
	// contract (lower-id initiator, compare-and-swap install,
	// busy-session deferral) so in-flight work is never dropped.
	//
	// Optimization, not correctness — traffic rides the relay
	// until (and unless) a direct path lands. Default true.
	// Silently ignored when the Rust cdylib was built without
	// `--features nat-traversal`.
	//
	// Pointer so the zero value stays distinguishable from an
	// explicit false: nil inherits the default (on), &false is the
	// kill switch. A plain bool would collapse "unset" into "off"
	// under `omitempty` and leave no way to disable the upgrade.
	AutoDirectUpgrade *bool `json:"auto_direct_upgrade,omitempty"`
}

// StreamConfig configures an opened mesh stream.
type StreamConfig struct {
	// Reliability: "reliable" | "fire_and_forget" (default).
	Reliability string `json:"reliability,omitempty"`

	// WindowBytes sets the initial send-credit window. Nil inherits the
	// 64 KiB default; a pointer to 0 disables backpressure entirely.
	//
	// Pointer for the same reason as AutoDirectUpgrade above: under
	// `omitempty` a plain uint32 collapses "unset" into "0", so the
	// documented unbounded mode was erased from the JSON before it
	// reached the C parser, which then applied the default. A caller
	// asking for no backpressure silently got 64 KiB of it. Use
	// UnboundedWindow() to spell it.
	WindowBytes *uint32 `json:"window_bytes,omitempty"`

	FairnessWeight uint8 `json:"fairness_weight,omitempty"`
}

// UnboundedWindow returns the WindowBytes value that disables
// backpressure. `WindowBytes: net.UnboundedWindow()` reads better than
// an inline pointer-to-zero, and is harder to write by accident.
func UnboundedWindow() *uint32 {
	var zero uint32
	return &zero
}

// WindowBytesOf returns a WindowBytes pointer for an explicit size.
func WindowBytesOf(n uint32) *uint32 {
	return &n
}

// StreamStats is a snapshot of a live stream's stats.
type StreamStats struct {
	TxSeq                uint64 `json:"tx_seq"`
	RxSeq                uint64 `json:"rx_seq"`
	InboundPending       uint64 `json:"inbound_pending"`
	LastActivityNs       uint64 `json:"last_activity_ns"`
	Active               bool   `json:"active"`
	BackpressureEvents   uint64 `json:"backpressure_events"`
	TxCreditRemaining    uint32 `json:"tx_credit_remaining"`
	TxWindow             uint32 `json:"tx_window"`
	CreditGrantsReceived uint64 `json:"credit_grants_received"`
	CreditGrantsSent     uint64 `json:"credit_grants_sent"`
}

// ChannelConfig mirrors the core `ChannelConfig`.
type ChannelConfig struct {
	Name         string `json:"name"`
	Visibility   string `json:"visibility,omitempty"` // "subnet-local" | "parent-visible" | "exported" | "global"
	Reliable     bool   `json:"reliable,omitempty"`
	RequireToken bool   `json:"require_token,omitempty"`

	// TokenRoots anchors token authorization: hex-encoded 32-byte
	// entity ids (64 hex chars each) whose signature may root a
	// presented token chain.
	//
	// Required whenever RequireToken is set. Core rejects every
	// authorization when token enforcement is on and no roots are
	// installed, so `RequireToken: true` on its own does not produce a
	// token-gated channel — it produces a permanently closed one.
	//
	// A nil slice means "not set". A non-nil EMPTY slice is sent as
	// `[]`, which core treats as token enforcement with no trusted
	// roots — a locked channel, exactly as in every other binding. (A
	// plain `omitempty` dropped it, so an empty roots list loaded from
	// config registered an OPEN channel; see MarshalJSON.)
	TokenRoots []string `json:"token_roots,omitempty"`

	Priority   uint8  `json:"priority,omitempty"`
	MaxRatePps uint32 `json:"max_rate_pps,omitempty"`

	// PublishCaps restricts who may publish on this channel. Set
	// when the publisher wants to limit publishing to its own
	// `CapabilitySet` satisfying the filter.
	PublishCaps *CapabilityFilter `json:"publish_caps,omitempty"`
	// SubscribeCaps restricts who may subscribe. Subscribers whose
	// announced caps miss this filter are rejected with
	// `ErrChannelAuth`.
	SubscribeCaps *CapabilityFilter `json:"subscribe_caps,omitempty"`
}

// MarshalJSON keeps `omitempty` for a nil TokenRoots but emits `[]` for
// an empty non-nil one, so `TokenRoots: []string{}` fails closed (core's
// `with_token_roots([])` requires a token and trusts no root) instead of
// silently registering an unauthenticated channel (SDK audit 2026-10-11).
func (c ChannelConfig) MarshalJSON() ([]byte, error) {
	type plain ChannelConfig
	if c.TokenRoots == nil || len(c.TokenRoots) > 0 {
		return json.Marshal(plain(c))
	}
	return json.Marshal(struct {
		plain
		TokenRoots []string `json:"token_roots"`
	}{plain: plain(c), TokenRoots: []string{}})
}

// PublishConfig mirrors the core `PublishConfig`.
type PublishConfig struct {
	Reliability string `json:"reliability,omitempty"` // "reliable" | "fire_and_forget"
	OnFailure   string `json:"on_failure,omitempty"`  // "best_effort" | "fail_fast" | "collect"
	MaxInflight uint32 `json:"max_inflight,omitempty"`

	// MaxWaitMs is how long to wait for a subscriber whose send window is
	// full, before it counts as failed. A pointer to 0 never waits. Nil, the
	// default, waits up to 5 seconds in reliable mode and not at all in
	// fire-and-forget.
	MaxWaitMs *uint64 `json:"max_wait_ms,omitempty"`
}

// PublishFailure carries one per-peer error from a Publish call.
type PublishFailure struct {
	NodeID  uint64 `json:"node_id"`
	Message string `json:"message"`
}

// PublishReport is returned by Publish.
type PublishReport struct {
	Attempted uint32           `json:"attempted"`
	Delivered uint32           `json:"delivered"`
	Errors    []PublishFailure `json:"errors"`
}

// RecvdEvent is one event drained from a shard inbox.
type RecvdEvent struct {
	ID          string
	Payload     []byte
	InsertionTs uint64
	ShardID     uint16
}

// ---------------------------------------------------------------------------
// MeshNode
// ---------------------------------------------------------------------------

// MeshNode is a multi-peer encrypted mesh handle.
type MeshNode struct {
	mu     sync.RWMutex
	handle *C.net_meshnode_t
	// ctorMu + shuttingDown gate the constructors of objects that bind
	// to this node (withHandleForChild) against Shutdown. Shutdown runs
	// its native call under the READ lock, so a constructor could slip in
	// beside it and hand back a client bound to a stopped node; it now
	// marks the node shutting down — waiting out any constructor already
	// in progress — before that call (code review 2026-10-11).
	ctorMu       sync.RWMutex
	shuttingDown bool
	// openMesh keeps a node of JoinOpenMesh on its mesh; nil for any other.
	openMesh *openMeshLink
}

// withHandleForChild runs fn with the live handle for a constructor that
// binds a long-lived object (an RPC / org / registry / fold-query client,
// a daemon runtime) to this node. Returns false — fn not run — once
// Shutdown has begun or the node is freed. fn must not block: Shutdown
// waits for every constructor in progress before it starts.
//
// The handle crosses as unsafe.Pointer because each cgo file declares its
// own C types (aggregator.go's TU has no net_meshnode_t).
func (m *MeshNode) withHandleForChild(fn func(h unsafe.Pointer)) bool {
	m.ctorMu.RLock()
	defer m.ctorMu.RUnlock()
	if m.shuttingDown {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return false
	}
	fn(unsafe.Pointer(m.handle))
	return true
}

// NewMeshNode opens a mesh node. Call Shutdown to cleanly tear down.
func NewMeshNode(cfg MeshConfig) (*MeshNode, error) {
	if cfg.SensingIncarnationPath != "" {
		// Exactly one source of the boot counter: a path that was silently
		// skipped would let a stale explicit value sign as a later boot.
		if cfg.SensingIncarnation != 0 {
			return nil, errors.New("net: SensingIncarnationPath and SensingIncarnation are mutually exclusive")
		}
		incarnation, err := SensingNextIncarnation(cfg.SensingIncarnationPath)
		if err != nil {
			return nil, err
		}
		cfg.SensingIncarnation = incarnation
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshal config: %w", err)
	}
	cCfg := C.CString(string(data))
	defer C.free(unsafe.Pointer(cCfg))

	var handle *C.net_meshnode_t
	code := C.net_mesh_new(cCfg, &handle)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	m := &MeshNode{handle: handle}
	runtime.SetFinalizer(m, (*MeshNode).free)
	return m, nil
}

func (m *MeshNode) free() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.handle != nil {
		m.openMesh.free()
		C.net_mesh_free(m.handle)
		m.handle = nil
		runtime.SetFinalizer(m, nil)
	}
}

// Shutdown gracefully tears down the node. Idempotent.
//
// Two phases. The native shutdown runs under the READ lock, alongside
// any in-flight call: it is what makes a SendBlocking parked in its
// backpressure retry loop fail and return. Only then is the write lock
// taken to free the handle. Taking the write lock first queued Shutdown
// behind that send — up to ~13 minutes — and, by RWMutex writer
// preference, froze every other method on the node meanwhile (SDK audit
// 2026-10-11).
func (m *MeshNode) Shutdown() error {
	// From here on no constructor binds a new object to this node; one
	// already in progress finishes first (see withHandleForChild).
	m.ctorMu.Lock()
	m.shuttingDown = true
	m.ctorMu.Unlock()

	m.mu.RLock()
	if m.handle == nil {
		m.mu.RUnlock()
		return nil
	}
	code := C.net_mesh_shutdown(m.handle)
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.handle == nil {
		return nil // a concurrent Shutdown freed it
	}
	m.openMesh.free()
	C.net_mesh_free(m.handle)
	m.handle = nil
	runtime.SetFinalizer(m, nil)
	if code == -8 { // NET_ERR_SHUTTING_DOWN
		// A concurrent Shutdown's native call won the guard; the node is
		// shut down either way.
		return nil
	}
	return meshErrorFromCode(code)
}

// PublicKey returns this node's Noise static public key, hex-encoded.
func (m *MeshNode) PublicKey() (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	code := C.net_mesh_public_key_hex(m.handle, &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	defer C.net_free_string(out)
	return copyCString(unsafe.Pointer(out), uint64(outLen))
}

// NodeID returns this node's u64 id.
func (m *MeshNode) NodeID() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return 0
	}
	return uint64(C.net_mesh_node_id(m.handle))
}

// arcClonePtr clones the inner `Arc<MeshNode>` and returns the raw
// pointer as `unsafe.Pointer`. Consumed by `NewMeshRpc` (and any
// future package-internal binding that needs an arc-clone the
// substrate side will take ownership of). Returns nil if the node
// is shutting down or has already been freed.
//
// The returned pointer is heap-allocated on the Rust side (a
// `Box<Arc<MeshNode>>`). The consumer takes ownership; callers MUST
// NOT free it directly.
func (m *MeshNode) arcClonePtr() unsafe.Pointer {
	var p unsafe.Pointer
	m.withHandleForChild(func(h unsafe.Pointer) {
		p = unsafe.Pointer(C.net_mesh_arc_clone((*C.net_meshnode_t)(h)))
	})
	return p
}

// EntityID returns this node's 32-byte ed25519 entity id. Matches
// `IdentityFromSeed(seed).EntityID()` when the mesh was constructed
// with `MeshConfig{IdentitySeedHex: hex.EncodeToString(seed), ...}`.
func (m *MeshNode) EntityID() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	out := make([]byte, 32)
	code := C.net_mesh_entity_id(m.handle, (*C.uint8_t)(unsafe.Pointer(&out[0])))
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	return out, nil
}

// Connect (initiator). Blocks until the handshake completes.
func (m *MeshNode) Connect(peerAddr, peerPubkeyHex string, peerNodeID uint64) error {
	cAddr := C.CString(peerAddr)
	defer C.free(unsafe.Pointer(cAddr))
	cPk := C.CString(peerPubkeyHex)
	defer C.free(unsafe.Pointer(cPk))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	code := C.net_mesh_connect(m.handle, cAddr, cPk, C.uint64_t(peerNodeID))
	return meshErrorFromCode(code)
}

// KeepAttached redials the peer whenever its session is missing, goes quiet or
// belongs to a process that was replaced. It uses the address and key that this
// node last dialed the peer with, and returns false if it never did; see
// KeepAttachedVia.
func (m *MeshNode) KeepAttached(peerNodeID uint64) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return false, ErrShuttingDown
	}
	return meshBoolFromCode(C.net_mesh_keep_attached(m.handle, C.uint64_t(peerNodeID)))
}

// KeepAttachedVia is KeepAttached, dialing the peer at via (the peer itself or
// a relay toward it) with its hex public key.
func (m *MeshNode) KeepAttachedVia(peerNodeID uint64, via, peerPubkeyHex string) error {
	cVia := C.CString(via)
	defer C.free(unsafe.Pointer(cVia))
	cPk := C.CString(peerPubkeyHex)
	defer C.free(unsafe.Pointer(cPk))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_keep_attached_via(m.handle, C.uint64_t(peerNodeID), cVia, cPk))
}

// ReleaseAttached stops keeping the peer attached, and returns whether it was
// kept. Its session, if any, stays.
func (m *MeshNode) ReleaseAttached(peerNodeID uint64) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return false, ErrShuttingDown
	}
	return meshBoolFromCode(C.net_mesh_release_attached(m.handle, C.uint64_t(peerNodeID)))
}

// AttachedPeers returns the peers this node keeps attached, ascending.
func (m *MeshNode) AttachedPeers() ([]uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	// Peers may be added between two calls, so ask until all fit.
	ids := make([]uint64, 16)
	for {
		var count C.size_t
		code := C.net_mesh_attached_peers(m.handle, (*C.uint64_t)(unsafe.Pointer(&ids[0])), C.size_t(len(ids)), &count)
		if err := meshErrorFromCode(code); err != nil {
			return nil, err
		}
		if n := int(count); n <= len(ids) {
			return ids[:n], nil
		}
		ids = make([]uint64, int(count))
	}
}

// meshBoolFromCode reads a code that is 1 for true, 0 for false, or an error.
func meshBoolFromCode(code C.int) (bool, error) {
	if code < 0 {
		return false, meshErrorFromCode(code)
	}
	return code > 0, nil
}

// Accept an incoming connection (responder). Returns the peer's wire address.
func (m *MeshNode) Accept(peerNodeID uint64) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	code := C.net_mesh_accept(m.handle, C.uint64_t(peerNodeID), &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	defer C.net_free_string(out)
	return copyCString(unsafe.Pointer(out), uint64(outLen))
}

// Start the receive loop, heartbeats, and router. Idempotent: nil when
// the node is running afterwards. ErrStartRefused when nothing was
// started because an Accept is still mid-handshake; retry once it
// returns.
func (m *MeshNode) Start() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_start(m.handle))
}

// ---------------------------------------------------------------------------
// NAT traversal
// ---------------------------------------------------------------------------
//
// Framing (plan §5, load-bearing): every one of these APIs is an
// *optimization*, not a connectivity requirement. Nodes behind
// NAT can always reach each other through the routed-handshake
// path. A NatType of "symmetric" or an ErrTraversal* is not a
// connectivity failure — traffic keeps riding the relay.
//
// Compiled when the Rust cdylib has `--features nat-traversal`.
// Bindings are always present at Go compile time so callers can
// link unconditionally; at runtime, an unsupported build surfaces
// as ErrTraversalUnsupported from the shared-library stubs.

// TraversalStats is the snapshot returned by
// MeshNode.TraversalStats(). Base counters are monotonic u64 —
// they never reset, so callers that want deltas can subtract
// successive snapshots. Two fields are exempt from delta math:
// PunchesFailed is derived at snapshot time (attempted −
// succeeded) and can decrease when an in-flight punch lands, and
// PortMappingRenewals resets to zero on each fresh mapping
// install. Difference only the base counters for rates.
//
//   - PunchesAttempted: the coordinator successfully mediated a
//     punch introduction. Increments per mediated attempt.
//   - PunchesSucceeded: subset of attempts that produced a direct
//     session. Always <= PunchesAttempted.
//   - PunchesFailed: derived at snapshot time — attempted minus
//     succeeded (a punch in flight counts as failed until it
//     resolves).
//   - RelayFallbacks: MeshNode.ConnectDirect resolutions that
//     stayed on the routed-handshake path — matrix-skipped pairs
//     plus punch-failed attempts.
//   - PunchTimeouts / PunchRejections / RendezvousNoRelay: failure
//     *cause* counters (deadline elapsed / typed coordinator
//     reject / no coordinator candidate). Causes include
//     pre-mediation failures, so they are not a partition of
//     PunchesFailed.
//   - UpgradesAttempted / UpgradesSucceeded / UpgradesDeferredBusy:
//     background direct-path upgrade activity (deferred-busy
//     upgrades retry later; they are not failures).
//   - PortMappingActive / PortMappingExternal /
//     PortMappingRenewals: UPnP / NAT-PMP / PCP port-mapping
//     state. PortMappingExternal is "" when no mapping is active.
type TraversalStats struct {
	PunchesAttempted     uint64
	PunchesSucceeded     uint64
	PunchesFailed        uint64
	RelayFallbacks       uint64
	PunchTimeouts        uint64
	PunchRejections      uint64
	RendezvousNoRelay    uint64
	UpgradesAttempted    uint64
	UpgradesSucceeded    uint64
	UpgradesDeferredBusy uint64
	PortMappingActive    bool
	PortMappingExternal  string
	PortMappingRenewals  uint64
}

// NatType returns this mesh's NAT classification as a stable
// string: "open" | "cone" | "symmetric" | "unknown". "unknown"
// is the pre-classification state; classification runs in the
// background after Start once >=2 peers are connected.
func (m *MeshNode) NatType() (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	code := C.net_mesh_nat_type(m.handle, &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	defer C.net_free_string(out)
	return copyCString(unsafe.Pointer(out), uint64(outLen))
}

// ReflexAddr returns this mesh's public-facing "ip:port" as
// observed by a remote peer, or the empty string when no
// reflex has been observed yet. Piggybacks on outbound
// capability announcements so peers can attempt direct
// connects without a separate discovery round-trip.
func (m *MeshNode) ReflexAddr() (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	code := C.net_mesh_reflex_addr(m.handle, &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	defer C.net_free_string(out)
	return copyCString(unsafe.Pointer(out), uint64(outLen))
}

// PeerNatType returns peerNodeID's NAT classification as
// advertised on its latest capability announcement. Returns
// "unknown" when the peer hasn't announced. The pair-type
// matrix treats "unknown" as "attempt direct, fall back on
// failure" — never as "don't attempt."
func (m *MeshNode) PeerNatType(peerNodeID uint64) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	code := C.net_mesh_peer_nat_type(
		m.handle, C.uint64_t(peerNodeID), &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	defer C.net_free_string(out)
	return copyCString(unsafe.Pointer(out), uint64(outLen))
}

// ProbeReflex sends one reflex probe to peerNodeID and returns
// the public "ip:port" the peer observed on the probe's UDP
// envelope. Useful for diagnosing misclassifications.
//
// Returns ErrTraversalReflexTimeout on probe timeout or
// ErrTraversalPeerNotReachable when we have no session with
// peerNodeID.
func (m *MeshNode) ProbeReflex(peerNodeID uint64) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	code := C.net_mesh_probe_reflex(
		m.handle, C.uint64_t(peerNodeID), &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	defer C.net_free_string(out)
	return copyCString(unsafe.Pointer(out), uint64(outLen))
}

// ReclassifyNat explicitly re-runs the classification sweep.
// The background loop takes care of this on its own cadence;
// call this after a suspected NAT rebind (gateway reboot,
// address change) to accelerate re-classification. No-op when
// fewer than 2 peers are connected. Never returns an error.
func (m *MeshNode) ReclassifyNat() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_reclassify_nat(m.handle))
}

// TraversalStats returns a cumulative snapshot of NAT-traversal
// counters — the full stage-5 shape, read via the v2 FFI call.
// See TraversalStats for per-field semantics.
func (m *MeshNode) TraversalStats() (TraversalStats, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return TraversalStats{}, ErrShuttingDown
	}
	var c C.net_traversal_stats_v2_t
	code := C.net_mesh_traversal_stats_v2(m.handle, &c)
	if err := meshErrorFromCode(code); err != nil {
		return TraversalStats{}, err
	}
	return TraversalStats{
		PunchesAttempted:     uint64(c.punches_attempted),
		PunchesSucceeded:     uint64(c.punches_succeeded),
		PunchesFailed:        uint64(c.punches_failed),
		RelayFallbacks:       uint64(c.relay_fallbacks),
		PunchTimeouts:        uint64(c.punch_timeouts),
		PunchRejections:      uint64(c.punch_rejections),
		RendezvousNoRelay:    uint64(c.rendezvous_no_relay),
		UpgradesAttempted:    uint64(c.upgrades_attempted),
		UpgradesSucceeded:    uint64(c.upgrades_succeeded),
		UpgradesDeferredBusy: uint64(c.upgrades_deferred_busy),
		PortMappingActive:    c.port_mapping_active != 0,
		PortMappingExternal:  C.GoString(&c.port_mapping_external[0]),
		PortMappingRenewals:  uint64(c.port_mapping_renewals),
	}, nil
}

// ConnectDirect establishes a session to peerNodeID via the
// rendezvous path, with coordinator mediating the introduction.
// The pair-type matrix picks between a direct handshake and a
// coordinated punch; either way the returned session is
// equivalent in correctness to Connect.
//
// Optimization, not correctness: ConnectDirect always resolves
// (on punch-failed, the session is established via the routed-
// handshake fallback). Inspect TraversalStats afterward to
// distinguish a successful punch from a relay fallback.
//
// Returns ErrTraversalPeerNotReachable when we have no cached
// reflex for peerNodeID, or ErrMeshHandshake on a socket-level
// handshake error.
func (m *MeshNode) ConnectDirect(
	peerNodeID uint64, peerPubkeyHex string, coordinator uint64,
) error {
	cPk := C.CString(peerPubkeyHex)
	defer C.free(unsafe.Pointer(cPk))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	code := C.net_mesh_connect_direct(
		m.handle,
		C.uint64_t(peerNodeID),
		cPk,
		C.uint64_t(coordinator),
	)
	return meshErrorFromCode(code)
}

// ConnectDirectAuto is ConnectDirect with the rendezvous
// coordinator auto-selected: the relay currently forwarding to
// the peer, then a relay-capable mutual peer, then any mutual
// peer. Punch-needing pairs with no candidate fail with
// ErrTraversalRendezvousNoRelay — the caller simply stays on the
// routed path, which is always available.
func (m *MeshNode) ConnectDirectAuto(
	peerNodeID uint64, peerPubkeyHex string,
) error {
	cPk := C.CString(peerPubkeyHex)
	defer C.free(unsafe.Pointer(cPk))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	code := C.net_mesh_connect_direct_auto(
		m.handle,
		C.uint64_t(peerNodeID),
		cPk,
	)
	return meshErrorFromCode(code)
}

// SetReflexOverride installs a runtime reflex override. Forces
// NatType() to "open" and ReflexAddr() to the supplied "ip:port"
// string, short-circuiting any further classifier sweeps.
//
// Runtime counterpart of the MeshConfig.ReflexOverride startup
// option — useful when a port-forward goes live mid-session or
// when a stage-4 port-mapping task has just installed a mapping.
// Optimization, not correctness: nodes without an override still
// reach every peer via the routed-handshake path.
//
// Returns ErrMeshInit on a malformed external address.
func (m *MeshNode) SetReflexOverride(external string) error {
	cExt := C.CString(external)
	defer C.free(unsafe.Pointer(cExt))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_set_reflex_override(m.handle, cExt))
}

// ClearReflexOverride drops a previously-installed reflex
// override. The classifier resumes on its normal cadence;
// ReflexAddr() clears to "" immediately so a between-sweep read
// doesn't return a stale override.
//
// No-op when no override is active — safe to call unconditionally
// on shutdown or revoke paths.
func (m *MeshNode) ClearReflexOverride() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_clear_reflex_override(m.handle))
}

// ---------------------------------------------------------------------------
// Streams
// ---------------------------------------------------------------------------

// MeshStream is an opaque handle to an open per-peer stream.
type MeshStream struct {
	mu     sync.RWMutex
	handle *C.net_mesh_stream_t
	// Parent node — kept alongside the stream so Send calls can
	// reach the owning runtime. The stream's own lifetime is bounded
	// by the node's.
	node *MeshNode
}

// OpenStream opens (or looks up) a stream to a connected peer.
// Repeated calls for the same (peer, streamID) are idempotent;
// first-open wins and later differing configs are logged and ignored.
func (m *MeshNode) OpenStream(peerNodeID, streamID uint64, cfg StreamConfig) (*MeshStream, error) {
	data, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshal stream cfg: %w", err)
	}
	var cCfg *C.char
	if string(data) != "{}" {
		cCfg = C.CString(string(data))
		defer C.free(unsafe.Pointer(cCfg))
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	var handle *C.net_mesh_stream_t
	code := C.net_mesh_open_stream(m.handle, C.uint64_t(peerNodeID), C.uint64_t(streamID), cCfg, &handle)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	s := &MeshStream{handle: handle, node: m}
	runtime.SetFinalizer(s, (*MeshStream).free)
	return s, nil
}

func (s *MeshStream) free() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handle != nil {
		C.net_mesh_stream_free(s.handle)
		s.handle = nil
		runtime.SetFinalizer(s, nil)
	}
}

// Close closes the underlying core stream and releases the handle.
// Idempotent, and it **discards the close status** — its signature is
// unchanged so existing `defer stream.Close()` callers keep working.
// Use [MeshStream.CloseErr] when the refusal matters.
//
// This used to call only `net_mesh_stream_free`, which drops the FFI
// handle and its Arc without touching core stream state. The state
// then survived until node shutdown, so a long-lived Go node could not
// release it eagerly, could not enforce a close/reopen epoch, and
// could not reopen the same stream id under a new configuration — the
// first open's config stayed in force. `net_mesh_close_stream` does
// both halves.
func (s *MeshStream) Close() {
	_ = s.CloseErr()
}

// CloseErr is [MeshStream.Close] with the core close status reported.
//
// The C close is handle-addressed and therefore lifetime-fenced: it
// refuses with [ErrSessionSuperseded] when this handle's session has
// been displaced, and with [ErrNotConnected] when a close+reopen on
// that same session replaced the stream lifetime. Either way the Go
// handle is still released and the finalizer cleared — it is inert
// regardless, and leaking it would be worse — so the error is
// information about whose state was NOT torn down, not a signal to
// retry. A second call is a no-op returning nil.
func (s *MeshStream) CloseErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handle == nil {
		return nil
	}
	code := C.net_mesh_close_stream(s.handle)
	s.handle = nil
	runtime.SetFinalizer(s, nil)
	return meshErrorFromCode(code)
}

// payloadPtrs builds the parallel (pointers, lengths) arrays the C
// ABI expects. cgo forbids passing Go pointers that transitively hold
// Go pointers; the outer arrays must therefore live in C memory. The
// payloads themselves (individual `[]byte`) are Go memory and get
// passed in as single-level pointers, which cgo allows — we pin them
// with `runtime.Pinner` so the GC can't move them during the C call.
//
// Returns a releaser that must be called after the C call returns to
// free the C allocations and unpin the payloads.
func payloadPtrs(payloads [][]byte) (
	pointers **C.uint8_t,
	lens *C.size_t,
	count C.size_t,
	release func(),
) {
	n := len(payloads)
	if n == 0 {
		return nil, nil, 0, func() {}
	}
	ptrBytes := C.size_t(n) * C.size_t(unsafe.Sizeof((*C.uint8_t)(nil)))
	lenBytes := C.size_t(n) * C.size_t(unsafe.Sizeof(C.size_t(0)))
	ptrArr := (*[1 << 28]*C.uint8_t)(C.malloc(ptrBytes))[:n:n]
	lenArr := (*[1 << 28]C.size_t)(C.malloc(lenBytes))[:n:n]
	var pinner runtime.Pinner
	for i, p := range payloads {
		if len(p) == 0 {
			// Any non-nil pointer is fine — C side gates on len.
			ptrArr[i] = (*C.uint8_t)(unsafe.Pointer(&ptrArr[0]))
			lenArr[i] = 0
		} else {
			pinner.Pin(&p[0])
			ptrArr[i] = (*C.uint8_t)(unsafe.Pointer(&p[0]))
			lenArr[i] = C.size_t(len(p))
		}
	}
	pointers = (**C.uint8_t)(unsafe.Pointer(&ptrArr[0]))
	lens = (*C.size_t)(unsafe.Pointer(&lenArr[0]))
	count = C.size_t(n)
	release = func() {
		pinner.Unpin()
		C.free(unsafe.Pointer(pointers))
		C.free(unsafe.Pointer(lens))
	}
	return
}

// Send a batch of payloads on the stream. Returns ErrBackpressure
// when the window is full (nothing sent — caller decides to drop /
// retry / buffer), ErrNotConnected when the peer is gone, or a
// transport error.
//
// Returns an *EventTooLargeError (matching ErrEventTooLarge, and
// carrying the refused event's size plus the limit that applied to
// this peer) when one payload is larger than the stream can carry.
// That refusal happens before the peer is resolved, so it takes
// precedence over ErrNotConnected, and nothing in the batch is
// sent.
//
// Holds the stream AND node read-locks through the C call so a
// concurrent Close/Shutdown can't race the native handles into a
// use-after-free. Concurrent sends run in parallel; Close waits.
func (s *MeshStream) Send(payloads [][]byte) error {
	ptrs, lens, count, release := payloadPtrs(payloads)
	defer release()
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.node
	if s.handle == nil || n == nil {
		return ErrShuttingDown
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.handle == nil {
		return ErrShuttingDown
	}
	var refusedSize, refusedLimit C.size_t
	code := C.net_mesh_send(s.handle, ptrs, lens, count, n.handle,
		&refusedSize, &refusedLimit)
	return sendErrorFromCode(code, refusedSize, refusedLimit)
}

// SendWithRetry absorbs ErrBackpressure for up to `maxRetries`
// exponential backoff steps. Credit from the receiver retries at once
// and does not use up a step. Other errors propagate immediately — including
// ErrEventTooLarge, which no amount of retrying can clear.
func (s *MeshStream) SendWithRetry(payloads [][]byte, maxRetries uint32) error {
	ptrs, lens, count, release := payloadPtrs(payloads)
	defer release()
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.node
	if s.handle == nil || n == nil {
		return ErrShuttingDown
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.handle == nil {
		return ErrShuttingDown
	}
	var refusedSize, refusedLimit C.size_t
	code := C.net_mesh_send_with_retry(s.handle, ptrs, lens, count,
		C.uint32_t(maxRetries), n.handle, &refusedSize, &refusedLimit)
	return sendErrorFromCode(code, refusedSize, refusedLimit)
}

// SendBlocking retries ErrBackpressure up to ~13 min worst case.
// ErrEventTooLarge is not retried: the payload, not the window, is
// the problem.
func (s *MeshStream) SendBlocking(payloads [][]byte) error {
	ptrs, lens, count, release := payloadPtrs(payloads)
	defer release()
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.node
	if s.handle == nil || n == nil {
		return ErrShuttingDown
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.handle == nil {
		return ErrShuttingDown
	}
	var refusedSize, refusedLimit C.size_t
	code := C.net_mesh_send_blocking(s.handle, ptrs, lens, count, n.handle,
		&refusedSize, &refusedLimit)
	return sendErrorFromCode(code, refusedSize, refusedLimit)
}

// StreamStats returns a snapshot. `nil` if the stream isn't open.
func (m *MeshNode) StreamStats(peerNodeID, streamID uint64) (*StreamStats, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	code := C.net_mesh_stream_stats(m.handle, C.uint64_t(peerNodeID), C.uint64_t(streamID), &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	defer C.net_free_string(out)
	js, err := copyCString(unsafe.Pointer(out), uint64(outLen))
	if err != nil {
		return nil, err
	}
	if js == "null" {
		return nil, nil
	}
	var s StreamStats
	if err := json.Unmarshal([]byte(js), &s); err != nil {
		return nil, fmt.Errorf("decode stream stats: %w", err)
	}
	return &s, nil
}

// ---------------------------------------------------------------------------
// Recv
// ---------------------------------------------------------------------------

// RecvShard drains up to `limit` events from a specific inbound shard.
func (m *MeshNode) RecvShard(shardID uint16, limit uint32) ([]RecvdEvent, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	var out *C.uint8_t
	var outLen C.size_t
	code := C.net_mesh_recv_shard_bytes(m.handle, C.uint16_t(shardID), C.uint32_t(limit), &out, &outLen)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	defer C.net_free_bytes(out, outLen)
	buf, err := viewCBuf(unsafe.Pointer(out), uint64(outLen))
	if err != nil {
		return nil, err
	}
	events, err := decodeShardRecords(buf)
	if err != nil {
		return nil, fmt.Errorf("decode recv_shard: %w", err)
	}
	return events, nil
}

// ---------------------------------------------------------------------------
// Channels
// ---------------------------------------------------------------------------

// RegisterChannel installs a channel config on this node. Subscribers
// must pass the publisher-side ACL before being added to the roster.
func (m *MeshNode) RegisterChannel(cfg ChannelConfig) error {
	data, err := json.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshal channel cfg: %w", err)
	}
	cCfg := C.CString(string(data))
	defer C.free(unsafe.Pointer(cCfg))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_register_channel(m.handle, cCfg))
}

// SubscribeChannel joins `channel` on `publisherNodeID`. Blocks until
// the Ack arrives. `ErrChannelAuth` when the publisher rejected as
// unauthorized, `ErrChannel` for other rejections.
func (m *MeshNode) SubscribeChannel(publisherNodeID uint64, channel string) error {
	cCh := C.CString(channel)
	defer C.free(unsafe.Pointer(cCh))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_subscribe_channel(m.handle, C.uint64_t(publisherNodeID), cCh))
}

// SubscribeChannelWithToken subscribes to `channel` on
// `publisherNodeID` while presenting a serialized `PermissionToken`
// (169 bytes — whatever `Identity.IssueToken` returned). This is one
// token, not a serialized `TokenChain` (`1 + count*169` bytes); chains
// are core-only and cannot be presented through this binding.
// Required when the publisher set `RequireToken=true` or when the
// subscriber's announced caps don't satisfy the publisher's
// `SubscribeCaps` filter.
//
// Malformed / truncated token bytes return `ErrTokenInvalidFormat`
// before any network I/O. Signature-tampered tokens surface as
// `ErrChannelAuth` (the publisher rejects the request).
func (m *MeshNode) SubscribeChannelWithToken(
	publisherNodeID uint64,
	channel string,
	token []byte,
) error {
	if len(token) == 0 {
		return ErrTokenInvalidFormat
	}
	cCh := C.CString(channel)
	defer C.free(unsafe.Pointer(cCh))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	code := C.net_mesh_subscribe_channel_with_token(
		m.handle,
		C.uint64_t(publisherNodeID),
		cCh,
		(*C.uint8_t)(unsafe.Pointer(&token[0])),
		C.size_t(len(token)),
	)
	// Map token errors first so callers can distinguish them from
	// the channel/auth code range.
	switch code {
	case -121, -122, -123, -124, -125, -126, -127:
		return identityErrorFromCode(code)
	}
	return meshErrorFromCode(code)
}

// UnsubscribeChannel is the idempotent counterpart of SubscribeChannel.
func (m *MeshNode) UnsubscribeChannel(publisherNodeID uint64, channel string) error {
	cCh := C.CString(channel)
	defer C.free(unsafe.Pointer(cCh))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return ErrShuttingDown
	}
	return meshErrorFromCode(C.net_mesh_unsubscribe_channel(m.handle, C.uint64_t(publisherNodeID), cCh))
}

// Publish fans one payload to every subscriber of `channel`.
func (m *MeshNode) Publish(channel string, payload []byte, cfg PublishConfig) (*PublishReport, error) {
	cCh := C.CString(channel)
	defer C.free(unsafe.Pointer(cCh))
	data, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshal publish cfg: %w", err)
	}
	var cCfg *C.char
	if string(data) != "{}" {
		cCfg = C.CString(string(data))
		defer C.free(unsafe.Pointer(cCfg))
	}
	var ptr *C.uint8_t
	var ln C.size_t
	if len(payload) > 0 {
		ptr = (*C.uint8_t)(unsafe.Pointer(&payload[0]))
		ln = C.size_t(len(payload))
	}
	var out *C.char
	var outLen C.size_t
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	code := C.net_mesh_publish(m.handle, cCh, ptr, ln, cCfg, &out, &outLen)
	runtime.KeepAlive(payload)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	defer C.net_free_string(out)
	js, err := copyCString(unsafe.Pointer(out), uint64(outLen))
	if err != nil {
		return nil, err
	}
	var report PublishReport
	if err := json.Unmarshal([]byte(js), &report); err != nil {
		return nil, fmt.Errorf("decode publish report: %w", err)
	}
	return &report, nil
}

// ---------------------------------------------------------------------------
// Gang-claim resource-island scheduler
// ---------------------------------------------------------------------------

// GangCriteria is the flat match criteria (serialized to JSON for the C
// ABI, which builds the core MatchCriteria internally). The scheduler is
// resource-agnostic: GPU specifics ride plain capability tags (e.g.
// "gpu:h100", "model:<hex>"). The Tags* fields + Region filter the host
// capability match (Region is host network-locality — subnet / zone); the
// Require* fields filter the island's resident capabilities. `Selection`
// is one of "least_loaded" (default) / "pack" / "load_band" / "lowest_id".
type GangCriteria struct {
	TagsAll          []string   `json:"tags_all,omitempty"`
	TagsAny          []string   `json:"tags_any,omitempty"`
	TagGroupsAll     [][]string `json:"tag_groups_all,omitempty"`
	Region           string     `json:"region,omitempty"`
	MinUnits         uint       `json:"min_units,omitempty"`
	MaxLoad          *float32   `json:"max_load,omitempty"`
	MaxP50LatencyUs  *uint32    `json:"max_p50_latency_us,omitempty"`
	RequireAll       []string   `json:"require_all,omitempty"`
	RequireAny       []string   `json:"require_any,omitempty"`
	Selection        string     `json:"selection,omitempty"`
	LoadBandTarget   *float32   `json:"load_band_target,omitempty"`
	PreferCapability *string    `json:"prefer_capability,omitempty"`
}

// IslandRecord is one island a node self-publishes. Its host is forced
// to this node. Capabilities are resident tags (e.g. "model:<hex>").
type IslandRecord struct {
	ID           uint64   `json:"id"`
	Units        []uint32 `json:"units"`
	Capabilities []string `json:"capabilities,omitempty"`
	Load         float32  `json:"load"`
	P50LatencyUs uint32   `json:"p50_latency_us"`
}

// PublishIslandTopology publishes this node's island record (host forced
// to self). Returns the peer fan-out count.
func (m *MeshNode) PublishIslandTopology(rec IslandRecord) (int, error) {
	data, err := json.Marshal(rec)
	if err != nil {
		return 0, fmt.Errorf("marshal island record: %w", err)
	}
	cJSON := C.CString(string(data))
	defer C.free(unsafe.Pointer(cJSON))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return 0, ErrShuttingDown
	}
	var count C.size_t
	code := C.net_mesh_publish_island_topology(m.handle, cJSON, &count)
	if err := meshErrorFromCode(code); err != nil {
		return 0, err
	}
	return int(count), nil
}

// MatchIslands matches islands against the criteria (read-only). Best
// island first; empty when nothing matched.
func (m *MeshNode) MatchIslands(crit GangCriteria) ([]uint64, error) {
	data, err := json.Marshal(crit)
	if err != nil {
		return nil, fmt.Errorf("marshal criteria: %w", err)
	}
	cJSON := C.CString(string(data))
	defer C.free(unsafe.Pointer(cJSON))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	// First pass: learn the total count, then fill a right-sized buffer.
	var count C.size_t
	code := C.net_mesh_match_islands(m.handle, cJSON, nil, 0, &count)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, nil
	}
	ids := make([]uint64, int(count))
	code = C.net_mesh_match_islands(
		m.handle, cJSON, (*C.uint64_t)(unsafe.Pointer(&ids[0])), count, &count)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	if int(count) < len(ids) {
		ids = ids[:int(count)]
	}
	return ids, nil
}

// ReserveIsland reserves island until untilUnixUs (wall-clock micros).
// Returns "won" if this node had heard of no other holder, "lost" otherwise.
//
// It is not a lock: another node that claimed at the same time can hold the
// island too. Neither is told, and reserving again in time returns "won" to
// both. For work that must not run twice use ClaimIslandExclusive.
func (m *MeshNode) ReserveIsland(island, untilUnixUs uint64) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var outcome C.int
	code := C.net_mesh_reserve_island(
		m.handle, C.uint64_t(island), C.uint64_t(untilUnixUs), &outcome)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	return claimOutcomeString(int(outcome)), nil
}

// ReleaseIsland releases island this node holds. Returns "lost" if this
// node wasn't the holder.
func (m *MeshNode) ReleaseIsland(island uint64) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return "", ErrShuttingDown
	}
	var outcome C.int
	code := C.net_mesh_release_island(m.handle, C.uint64_t(island), &outcome)
	if err := meshErrorFromCode(code); err != nil {
		return "", err
	}
	return claimOutcomeString(int(outcome)), nil
}

// ClaimIsland matches + reserves the first available island in one
// call. Returns (id, true, nil) on success, or (0, false, nil) when
// nothing matched / all contended. It is not a lock, as for ReserveIsland.
func (m *MeshNode) ClaimIsland(crit GangCriteria, untilUnixUs uint64) (uint64, bool, error) {
	data, err := json.Marshal(crit)
	if err != nil {
		return 0, false, fmt.Errorf("marshal criteria: %w", err)
	}
	cJSON := C.CString(string(data))
	defer C.free(unsafe.Pointer(cJSON))
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return 0, false, ErrShuttingDown
	}
	var found C.int
	var island C.uint64_t
	code := C.net_mesh_claim_island(
		m.handle, cJSON, C.uint64_t(untilUnixUs), &found, &island)
	if err := meshErrorFromCode(code); err != nil {
		return 0, false, err
	}
	if found == 0 {
		return 0, false, nil
	}
	return uint64(island), true, nil
}

func claimOutcomeString(code int) string {
	if code == 0 {
		return "won"
	}
	return "lost"
}
