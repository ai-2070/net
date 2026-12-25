// ABI-stability regression tests for the Go binding's error
// surface. These pin the wire-format SDK callers match on:
//
//   1. The `daemon:` / `migration:` / `traversal:` / `channel:`
//      message prefixes produced by `*DaemonError`,
//      `*DuplicateKindError`, `*MigrationError`, and the
//      package-level `Err*` sentinels.
//   2. The stable `MigrationErrorKind` string vocabulary — a
//      binding release that renames one of these breaks every
//      caller's switch statement, so each kind gets a hard-
//      coded equality assertion.
//   3. `parseMigrationError` correctly lifts every valid kind
//      out of a synthesized `daemon: migration: <kind>[: detail]`
//      message, and demotes unknown kinds to
//      `MigrationErrKindUnknown` (forward-compat contract).
//
// These tests don't touch any cgo handle and require no live
// mesh — they operate on the Go-side type surface only, so a
// rename in `migration.go` flags here before it propagates into
// an SDK release.
//
// Corresponds to TEST_COVERAGE_PLAN §P3-15.
//
// The FFI round-trip test that actually exercises the Go↔C
// uint64 boundary lives in `abi_stability_cgo_test.go`, gated
// on `//go:build test_helpers` — cgo directives aren't allowed
// inside `_test.go` files, so the helper lives in a paired
// non-test file with the same build tag.

package net

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// TestABIStabilityDaemonErrorPrefix pins that *DaemonError always
// serializes with exactly the "daemon: " prefix. Any other prefix
// would break `classifyError`-style helpers on the Node side and
// the `migration_error_kind` parser on the Python side, since
// they share this envelope convention.
func TestABIStabilityDaemonErrorPrefix(t *testing.T) {
	cases := []struct {
		name string
		msg  string
		want string
	}{
		{"empty message", "", "daemon: "},
		{"simple detail", "factory not found", "daemon: factory not found"},
		{"nested prefix", "migration: not-ready", "daemon: migration: not-ready"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := &DaemonError{Message: tc.msg}
			if got := e.Error(); got != tc.want {
				t.Fatalf("DaemonError.Error() = %q, want %q — \"daemon: \" prefix is a wire contract", got, tc.want)
			}
		})
	}
}

// TestABIStabilityDuplicateKindErrorFormat pins the exact format
// string `DuplicateKindError` emits — callers who regex on the
// kind name (for structured dispatch) depend on it staying in
// single-quotes.
func TestABIStabilityDuplicateKindErrorFormat(t *testing.T) {
	e := &DuplicateKindError{Kind: "counter"}
	const want = "daemon: factory for kind 'counter' is already registered"
	if got := e.Error(); got != want {
		t.Fatalf("DuplicateKindError.Error() = %q, want %q", got, want)
	}
}

// TestABIStabilityTraversalSentinels pins every `ErrTraversal*`
// sentinel's `.Error()` value. `errors.Is` relies on pointer
// equality, but callers that log+match on substrings (common in
// operator tooling) need the string values stable too.
func TestABIStabilityTraversalSentinels(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"ReflexTimeout", ErrTraversalReflexTimeout, "traversal: reflex-timeout"},
		{"PeerNotReachable", ErrTraversalPeerNotReachable, "traversal: peer-not-reachable"},
		{"Transport", ErrTraversalTransport, "traversal: transport"},
		{"RendezvousNoRelay", ErrTraversalRendezvousNoRelay, "traversal: rendezvous-no-relay"},
		{"RendezvousRejected", ErrTraversalRendezvousRejected, "traversal: rendezvous-rejected"},
		{"PunchFailed", ErrTraversalPunchFailed, "traversal: punch-failed"},
		{"PortMapUnavailable", ErrTraversalPortMapUnavailable, "traversal: port-map-unavailable"},
		{"Unsupported", ErrTraversalUnsupported, "traversal: unsupported"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err == nil {
				t.Fatalf("sentinel is nil — removed without replacement?")
			}
			if got := tc.err.Error(); got != tc.want {
				t.Fatalf("sentinel %q = %q, want %q", tc.name, got, tc.want)
			}
			if !strings.HasPrefix(tc.err.Error(), "traversal: ") {
				t.Fatalf("sentinel %q lost the \"traversal: \" prefix", tc.name)
			}
		})
	}
}

// TestABIStabilityChannelAuthSentinel pins the channel error.
func TestABIStabilityChannelAuthSentinel(t *testing.T) {
	if ErrChannelAuth == nil {
		t.Fatal("ErrChannelAuth sentinel is nil")
	}
	const want = "channel: unauthorized"
	if got := ErrChannelAuth.Error(); got != want {
		t.Fatalf("ErrChannelAuth = %q, want %q", got, want)
	}
}

// TestABIStabilityMigrationErrorKinds pins every
// `MigrationErrorKind` string literal. The set + values are the
// cross-binding vocabulary: renaming "not-ready" to "notReady"
// breaks Go, Python, *and* Node callers simultaneously, so the
// assertion is deliberately strict (not lower/upper-case
// insensitive).
func TestABIStabilityMigrationErrorKinds(t *testing.T) {
	cases := []struct {
		kind MigrationErrorKind
		want string
	}{
		{MigrationErrKindNotReady, "not-ready"},
		{MigrationErrKindFactoryNotFound, "factory-not-found"},
		{MigrationErrKindComputeNotSupported, "compute-not-supported"},
		{MigrationErrKindStateFailed, "state-failed"},
		{MigrationErrKindAlreadyMigrating, "already-migrating"},
		{MigrationErrKindIdentityTransportFailed, "identity-transport-failed"},
		{MigrationErrKindNotReadyTimeout, "not-ready-timeout"},
		{MigrationErrKindOutcomeUnknown, "outcome-unknown"},
		{MigrationErrKindDaemonNotFound, "daemon-not-found"},
		{MigrationErrKindTargetUnavailable, "target-unavailable"},
		{MigrationErrKindWrongPhase, "wrong-phase"},
		{MigrationErrKindSnapshotTooLarge, "snapshot-too-large"},
		{MigrationErrKindUnknown, "unknown"},
	}
	for _, tc := range cases {
		if string(tc.kind) != tc.want {
			t.Errorf("MigrationErrorKind %q bound to %q, want %q", tc.want, string(tc.kind), tc.want)
		}
	}
}

// TestABIStabilityParseMigrationErrorRoundTrip pins the parser:
// for every known kind, a synthesized `migration: <kind>[: detail]`
// message on a `DaemonError` lifts into a typed `*MigrationError`
// carrying exactly that kind. Unknown kinds demote to
// `MigrationErrKindUnknown` so SDK callers never see a nil or a
// surprise string.
func TestABIStabilityParseMigrationErrorRoundTrip(t *testing.T) {
	knownKinds := []MigrationErrorKind{
		MigrationErrKindNotReady,
		MigrationErrKindFactoryNotFound,
		MigrationErrKindComputeNotSupported,
		MigrationErrKindStateFailed,
		MigrationErrKindAlreadyMigrating,
		MigrationErrKindIdentityTransportFailed,
		MigrationErrKindNotReadyTimeout,
		MigrationErrKindOutcomeUnknown,
		MigrationErrKindDaemonNotFound,
		MigrationErrKindTargetUnavailable,
		MigrationErrKindWrongPhase,
		MigrationErrKindSnapshotTooLarge,
	}
	for _, k := range knownKinds {
		t.Run(string(k), func(t *testing.T) {
			// Tag-only form.
			d := &DaemonError{Message: "migration: " + string(k)}
			me := parseMigrationError(d)
			if me == nil {
				t.Fatalf("parseMigrationError returned nil for tag-only kind %q", k)
			}
			if me.Kind != k {
				t.Errorf("kind = %q, want %q", me.Kind, k)
			}
			if me.Detail != "" {
				t.Errorf("detail = %q, want empty for tag-only form", me.Detail)
			}

			// Tag + detail form.
			d2 := &DaemonError{Message: "migration: " + string(k) + ": boom"}
			me2 := parseMigrationError(d2)
			if me2 == nil {
				t.Fatalf("parseMigrationError returned nil for tag+detail kind %q", k)
			}
			if me2.Kind != k {
				t.Errorf("kind with detail = %q, want %q", me2.Kind, k)
			}
			if me2.Detail != "boom" {
				t.Errorf("detail = %q, want %q", me2.Detail, "boom")
			}

			// Errors.As must still reach the underlying *DaemonError
			// — callers who catch the broader type keep working.
			var de *DaemonError
			if !errors.As(me, &de) {
				t.Fatalf("errors.As(*MigrationError, *DaemonError) must succeed")
			}
			if !strings.HasPrefix(de.Error(), "daemon: migration: ") {
				t.Errorf("wrapped DaemonError prefix broken: %q", de.Error())
			}
		})
	}

	// Unknown kind demotes to MigrationErrKindUnknown (forward
	// compat — newer Rust vocabulary must not crash older Go).
	d := &DaemonError{Message: "migration: future-kind-never-seen"}
	me := parseMigrationError(d)
	if me == nil {
		t.Fatal("parseMigrationError must not return nil for a well-formed migration: message with unknown kind")
	}
	if me.Kind != MigrationErrKindUnknown {
		t.Errorf("unknown kind = %q, want MigrationErrKindUnknown (%q)", me.Kind, MigrationErrKindUnknown)
	}

	// Non-migration bodies must not lift — returning nil lets
	// `migrationErr` fall back to the raw *DaemonError.
	d2 := &DaemonError{Message: "factory not found"}
	if parseMigrationError(d2) != nil {
		t.Errorf("parseMigrationError must return nil for a non-migration-prefixed message")
	}
	if parseMigrationError(nil) != nil {
		t.Errorf("parseMigrationError(nil) must return nil")
	}
}

// TestABIStabilityTransportDeclsMatchCanonicalHeader pins go/net.h's
// copies of the transport functions to the canonical
// include/net_transport.h. header_parity_test.go keeps go/net.h and
// net.go.h in step, but neither of those is the transport surface's
// own header, so without this a parameter edit there would leave the
// Go mirror silently stale. (GO_BINDING_CONSOLIDATION_AND_BLOBS_PLAN.md,
// "Header closure".)
func TestABIStabilityTransportDeclsMatchCanonicalHeader(t *testing.T) {
	requireCrateTree(t)
	canonical := parseHeader(t, "../net/crates/net/include/net_transport.h")
	mirror := parseHeader(t, "net.h")
	if len(canonical.fns) == 0 {
		t.Fatal("parsed no functions from net_transport.h")
	}
	for name, params := range canonical.fns {
		got, ok := mirror.fns[name]
		if !ok {
			t.Errorf("go/net.h does not declare %s (declared in net_transport.h)", name)
			continue
		}
		if got != params {
			t.Errorf("%s parameters differ:\n  net_transport.h: (%s)\n  go/net.h:        (%s)", name, params, got)
		}
		if want, got := canonical.rets[name], mirror.rets[name]; got != want {
			t.Errorf("%s return type differs: net_transport.h %q, go/net.h %q", name, want, got)
		}
	}
}

// TestABIStabilityTransferCodes pins every transfer-band constant in
// net_transport.h to the Go sentinel callers match with errors.Is, and
// that each one is still an ErrTransfer.
func TestABIStabilityTransferCodes(t *testing.T) {
	want := map[string]error{
		"NET_ERR_TRANSFER_NOT_FOUND":            ErrTransferNotFound,
		"NET_ERR_TRANSFER_HASH_MISMATCH":        ErrTransferHashMismatch,
		"NET_ERR_TRANSFER_ALL_PEERS_FAILED":     ErrTransferAllPeersFailed,
		"NET_ERR_TRANSFER_ENGINE_NOT_INSTALLED": ErrTransferEngineNotInstalled,
		"NET_ERR_TRANSFER_BACKEND":              ErrTransferBackend,
		"NET_ERR_TRANSFER_INVALID_ARGUMENT":     ErrTransferInvalidArgument,
		"NET_ERR_DIR_INVALID_MANIFEST":          ErrDirInvalidManifest,
		"NET_ERR_DIR_PATH_INVALID":              ErrDirPathInvalid,
		"NET_ERR_DIR_IO":                        ErrDirIO,
		"NET_ERR_TRANSFER_TOO_LARGE":            ErrTransferTooLarge,
		// Mapped, but to a message rather than a dedicated sentinel.
		"NET_ERR_TRANSFER_CANCELLED":     ErrTransfer,
		"NET_ERR_TRANSFER_NULL_POINTER":  ErrTransfer,
		"NET_ERR_TRANSFER_SHUTTING_DOWN": ErrTransfer,
		"NET_ERR_TRANSFER_PANIC":         ErrTransfer,
		// Not in the transport band: the feature-off transport stubs return
		// it, so net_transport.h declares it (guarded; net.go.h and
		// net_cortex.h declare the same value).
		"NET_ERR_FEATURE_NOT_BUILT": ErrFeatureNotBuilt,
	}
	h := parseHeader(t, "../net/crates/net/include/net_transport.h")
	seen := 0
	for name, raw := range h.consts {
		if !strings.HasPrefix(name, "NET_ERR_") {
			continue
		}
		seen++
		sentinel, ok := want[name]
		if !ok {
			t.Errorf("%s (%s) has no pinned Go mapping; add it here and to transferErrorFromInt", name, raw)
			continue
		}
		code, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("%s = %q is not an integer", name, raw)
		}
		got := transferErrorFromInt(code)
		if !errors.Is(got, sentinel) || !errors.Is(got, ErrTransfer) {
			t.Errorf("%s (%d) maps to %v, want %v (and ErrTransfer)", name, code, got, sentinel)
		}
		if strings.Contains(got.Error(), "unknown code") {
			t.Errorf("%s (%d) falls through to the unknown-code branch", name, code)
		}
	}
	if seen != len(want) {
		t.Errorf("net_transport.h has %d NET_ERR_* constants, the pin table has %d", seen, len(want))
	}
}

// TestABIStabilityCortexDeclsMatchCanonicalHeader pins go/net_cortex.h to
// the canonical include/net_cortex.h function-for-function. No other test
// compares that pair (header_parity_test.go covers net.h / net.go.h), so
// an S3/S4 declaration added to one copy only would otherwise go unseen
// until a C consumer of the other tripped on it.
func TestABIStabilityCortexDeclsMatchCanonicalHeader(t *testing.T) {
	requireCrateTree(t)
	canonical := parseHeader(t, "../net/crates/net/include/net_cortex.h")
	mirror := parseHeader(t, "net_cortex.h")
	if len(canonical.fns) == 0 {
		t.Fatal("parsed no functions from net_cortex.h")
	}
	for _, name := range onlyIn(canonical.fns, mirror.fns) {
		t.Errorf("%s is declared in include/net_cortex.h but not go/net_cortex.h", name)
	}
	for _, name := range onlyIn(mirror.fns, canonical.fns) {
		t.Errorf("%s is declared in go/net_cortex.h but not include/net_cortex.h", name)
	}
	for name, params := range canonical.fns {
		if got, ok := mirror.fns[name]; ok && got != params {
			t.Errorf("%s parameters differ:\n  include: (%s)\n  go:      (%s)", name, params, got)
		}
		if got, ok := mirror.rets[name]; ok && got != canonical.rets[name] {
			t.Errorf("%s return type differs: include %q, go %q", name, canonical.rets[name], got)
		}
	}
}

// TestABIStabilityBlobV3ArityMatchesRust pins the six S6 declarations in
// go/net.h to their Rust definitions in src/ffi/blob.rs by parameter count.
// The header-parity tests compare the two headers with each other but never
// with Rust, and cgo only checks the header: an extra or missing Rust
// parameter would link and then read garbage.
func TestABIStabilityBlobV3ArityMatchesRust(t *testing.T) {
	requireCrateTree(t)
	src, err := os.ReadFile("../net/crates/net/src/ffi/blob.rs")
	if err != nil {
		t.Fatalf("read src/ffi/blob.rs: %v", err)
	}
	h := parseHeader(t, "net.h")
	for _, name := range []string{
		"net_mesh_blob_adapter_new_v2",
		"net_mesh_blob_adapter_fetch_range",
		"net_mesh_blob_adapter_store_tree",
		"net_mesh_blob_adapter_repair_blob",
		"net_mesh_blob_adapter_tree_node_cache_stats",
		"net_blob_ref_describe",
	} {
		re := regexp.MustCompile(`pub unsafe extern "C" fn ` + name + `\(([^)]*)\)`)
		m := re.FindStringSubmatch(string(src))
		if m == nil {
			t.Errorf("%s: no Rust definition in src/ffi/blob.rs", name)
			continue
		}
		rustParams := 0
		for _, p := range strings.Split(m[1], ",") {
			if strings.TrimSpace(p) != "" {
				rustParams++
			}
		}
		params, ok := h.fns[name]
		if !ok {
			t.Errorf("%s: not declared in go/net.h", name)
			continue
		}
		headerParams := strings.Count(params, ",") + 1
		if rustParams != headerParams {
			t.Errorf("%s: Rust takes %d parameters, go/net.h declares %d (%s)", name, rustParams, headerParams, params)
		}
	}
}

// TestABIStabilityGreedyCacheForArityMatchesRust pins the gap G-A entry
// point: declared in go/net_cortex.h with the same parameter count as its
// Rust definition (both the dataforts and the feature-off stub).
func TestABIStabilityGreedyCacheForArityMatchesRust(t *testing.T) {
	requireCrateTree(t)
	src, err := os.ReadFile("../net/crates/net/src/ffi/cortex.rs")
	if err != nil {
		t.Fatal(err)
	}
	defs := regexp.MustCompile(`pub unsafe extern "C" fn net_redex_greedy_cache_for\(([^)]*)\)`).FindAllStringSubmatch(string(src), -1)
	if len(defs) != 2 {
		t.Fatalf("want the dataforts definition and its stub, found %d", len(defs))
	}
	h := parseHeader(t, "net_cortex.h")
	params, ok := h.fns["net_redex_greedy_cache_for"]
	if !ok {
		t.Fatal("net_redex_greedy_cache_for is not declared in go/net_cortex.h")
	}
	want := strings.Count(params, ",") + 1
	for _, d := range defs {
		got := 0
		for _, p := range strings.Split(d[1], ",") {
			if strings.TrimSpace(p) != "" {
				got++
			}
		}
		if got != want {
			t.Errorf("Rust definition takes %d parameters, the header declares %d", got, want)
		}
	}
}

// TestABIStabilityRetentionSweepMatchesRust pins the two retention-sweep
// entry points: each is defined once in the Rust FFI, declared in
// go/net_cortex.h, takes exactly its handle, and the two take DIFFERENT
// handle types. Swapping them compiles on neither side by accident: the
// file form on a manager handle would read a RedexHandle as a
// RedexFileHandle.
func TestABIStabilityRetentionSweepMatchesRust(t *testing.T) {
	requireCrateTree(t)
	src, err := os.ReadFile("../net/crates/net/src/ffi/cortex.rs")
	if err != nil {
		t.Fatal(err)
	}
	h := parseHeader(t, "net_cortex.h")
	for _, c := range []struct{ name, rustParam, cParam string }{
		{"net_redex_file_sweep_retention", "*mut RedexFileHandle", "net_redex_file_t*"},
		{"net_redex_sweep_retention", "*mut RedexHandle", "net_redex_t*"},
	} {
		re := regexp.MustCompile(`pub unsafe extern "C" fn ` + c.name + `\(([^)]*)\) -> c_int`)
		defs := re.FindAllStringSubmatch(string(src), -1)
		if len(defs) != 1 {
			t.Errorf("%s: want one Rust definition returning c_int, found %d", c.name, len(defs))
			continue
		}
		if got := strings.TrimSpace(defs[0][1]); got != "handle: "+c.rustParam {
			t.Errorf("%s: Rust takes (%s), want (handle: %s)", c.name, got, c.rustParam)
		}
		params, ok := h.fns[c.name]
		if !ok {
			t.Errorf("%s is not declared in go/net_cortex.h", c.name)
			continue
		}
		if got := strings.Join(strings.Fields(params), " "); got != c.cParam+" handle" {
			t.Errorf("%s: header declares (%s), want (%s handle)", c.name, got, c.cParam)
		}
	}
}

// TestABIStabilityBlobOwnedRegistrationMatchesRust pins the S5b surface
// (gap G-B): the owned registration's arity, and the vtable's entry order,
// which C reads positionally. A field added, dropped or reordered on either
// side would make the substrate call the wrong Go trampoline.
func TestABIStabilityBlobOwnedRegistrationMatchesRust(t *testing.T) {
	requireCrateTree(t)
	srcBytes, err := os.ReadFile("../net/crates/net/src/ffi/blob.rs")
	if err != nil {
		t.Fatal(err)
	}
	src := string(srcBytes)
	def := regexp.MustCompile(`pub unsafe extern "C" fn net_blob_register_callback_adapter_owned\(([^)]*)\)`).FindStringSubmatch(src)
	if def == nil {
		t.Fatal("net_blob_register_callback_adapter_owned is not defined in src/ffi/blob.rs")
	}
	h := parseHeader(t, "net.h")
	params, ok := h.fns["net_blob_register_callback_adapter_owned"]
	if !ok {
		t.Fatal("net_blob_register_callback_adapter_owned is not declared in go/net.h")
	}
	got := 0
	for _, p := range strings.Split(def[1], ",") {
		if strings.TrimSpace(p) != "" {
			got++
		}
	}
	if want := strings.Count(params, ",") + 1; got != want {
		t.Errorf("Rust definition takes %d parameters, the header declares %d", got, want)
	}

	rustStruct := regexp.MustCompile(`(?s)pub struct NetBlobAdapterVtable \{(.*?)\n\}`).FindStringSubmatch(src)
	if rustStruct == nil {
		t.Fatal("NetBlobAdapterVtable not found in src/ffi/blob.rs")
	}
	var rustFields []string
	for _, m := range regexp.MustCompile(`(?m)^\s*pub (\w+):`).FindAllStringSubmatch(rustStruct[1], -1) {
		rustFields = append(rustFields, m[1])
	}
	hdr, err := os.ReadFile("net.h")
	if err != nil {
		t.Fatal(err)
	}
	cStruct := regexp.MustCompile(`(?s)typedef struct net_blob_adapter_vtable_s \{(.*?)\} net_blob_adapter_vtable_t;`).FindStringSubmatch(string(hdr))
	if cStruct == nil {
		t.Fatal("net_blob_adapter_vtable_t not found in go/net.h")
	}
	var cFields []string
	for _, m := range regexp.MustCompile(`\(\*(\w+)\)`).FindAllStringSubmatch(cStruct[1], -1) {
		cFields = append(cFields, m[1])
	}
	want := []string{"store", "fetch", "fetch_range", "exists", "free_buffer"}
	if strings.Join(rustFields, ",") != strings.Join(want, ",") {
		t.Errorf("Rust vtable fields = %v, want %v", rustFields, want)
	}
	if strings.Join(cFields, ",") != strings.Join(want, ",") {
		t.Errorf("C vtable fields = %v, want %v", cFields, want)
	}
}

// TestABIStabilityHeadersDeclareReturnedCodes pins the return codes C1's
// audit found declared nowhere (C_SDK_CONSUMER_VERIFICATION_PLAN.md) to the
// headers Go compiles against. Each is declared in go/net.h or
// go/net_cortex.h with the value the Rust FFI returns, and the blob band and
// NET_ERR_FEATURE_NOT_BUILT map to their Go sentinels. Before, the whole
// NET_ERR_BLOB_* band and the cortex read-your-writes codes existed only in
// Rust and as bare numbers in Go, and header comments told C callers to
// compare against names no header declared.
func TestABIStabilityHeadersDeclareReturnedCodes(t *testing.T) {
	requireCrateTree(t)
	rust := map[string]string{}
	re := regexp.MustCompile(`(?m)^\s*pub(?:\(crate\))? const (NET_ERR_\w+): c_int = (-?\d+);`)
	for _, f := range []string{"blob.rs", "cortex.rs", "mesh.rs"} {
		src, err := os.ReadFile("../net/crates/net/src/ffi/" + f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range re.FindAllStringSubmatch(string(src), -1) {
			rust[m[1]] = m[2]
		}
	}
	blob := map[string]error{
		"NET_ERR_BLOB_DECODE":                 ErrBlobDecode,
		"NET_ERR_BLOB_DUPLICATE_ID":           ErrBlobDuplicateID,
		"NET_ERR_BLOB_NOT_REGISTERED":         ErrBlobNotRegistered,
		"NET_ERR_BLOB_NOT_FOUND":              ErrBlobNotFound,
		"NET_ERR_BLOB_HASH_MISMATCH":          ErrBlobHashMismatch,
		"NET_ERR_BLOB_BACKEND":                ErrBlobBackend,
		"NET_ERR_BLOB_UNSUPPORTED_SCHEME":     ErrBlobUnsupportedScheme,
		"NET_ERR_BLOB_PANIC":                  ErrBlob,
		"NET_ERR_BLOB_ADAPTER_NOT_CONFIGURED": ErrBlob,
		"NET_ERR_BLOB_ADAPTER_NOT_REGISTERED": ErrBlobNotRegistered,
		"NET_ERR_BLOB_UNAUTHORIZED":           ErrBlobUnauthorized,
		"NET_ERR_BLOB_INVALID_ARGUMENT":       ErrBlobInvalidArgument,
		"NET_ERR_FEATURE_NOT_BUILT":           ErrFeatureNotBuilt,
	}
	declared := map[string][]string{
		"net.h": {"NET_ERR_GANG_INVALID"},
		"net_cortex.h": {
			"NET_ERR_TIMEOUT", "NET_ERR_STREAM_ENDED", "NET_ERR_WRONG_ORIGIN",
			"NET_ERR_QUEUE_FULL", "NET_ERR_FOLD_STOPPED", "NET_ERR_FEATURE_NOT_BUILT",
			"NET_ERR_PANIC", "NET_ERR_WRONG_CHANNEL",
		},
	}
	for name := range blob {
		declared["net.h"] = append(declared["net.h"], name)
	}
	for file, names := range declared {
		h := parseHeader(t, file)
		for _, name := range names {
			got, ok := h.consts[name]
			if !ok {
				t.Errorf("go/%s does not declare %s", file, name)
				continue
			}
			want, ok := rust[name]
			if !ok {
				t.Errorf("%s is declared in go/%s but defined in no src/ffi file read here", name, file)
				continue
			}
			if got != want {
				t.Errorf("%s is %s in go/%s but %s in Rust", name, got, file, want)
			}
			sentinel, ok := blob[name]
			if !ok || file != "net.h" {
				continue
			}
			code, err := strconv.Atoi(got)
			if err != nil {
				t.Fatalf("%s = %q is not an integer", name, got)
			}
			if err := blobRegistryErrorFromInt(code); !errors.Is(err, sentinel) || !errors.Is(err, ErrBlob) {
				t.Errorf("%s (%d) maps to %v, want %v (and ErrBlob)", name, code, err, sentinel)
			}
		}
	}
}

// TestABIStabilityObserverPreambleMatchesNetRpcHeader pins the nRPC call
// observer Go declares in its own cgo preamble (go/mesh_rpc_typed.go) to the
// declaration net_rpc.h now publishes for C consumers: the RpcCallEventC
// fields in order, and the status / direction discriminants. Go does not
// include net_rpc.h, so the two copies can drift; rustc's layout of the
// struct is pinned separately by tests/c_abi/layout.json (C1 check 4).
func TestABIStabilityObserverPreambleMatchesNetRpcHeader(t *testing.T) {
	requireCrateTree(t)
	header, err := os.ReadFile("../net/crates/net/include/net_rpc.h")
	if err != nil {
		t.Fatal(err)
	}
	preamble, err := os.ReadFile("mesh_rpc_typed.go")
	if err != nil {
		t.Fatal(err)
	}
	structRe := regexp.MustCompile(`typedef\s+struct\s+RpcCallEventC\s*\{([^}]*)\}\s*RpcCallEventC\s*;`)
	// The header's field lines carry comments; the preamble lives inside a Go
	// block comment (that is what a cgo preamble is), so only the header is
	// stripped.
	fields := func(src []byte, what string, strip bool) []string {
		body := string(src)
		if strip {
			body = blockCommentRe.ReplaceAllString(body, "")
			body = lineCommentRe.ReplaceAllString(body, "")
		}
		m := structRe.FindStringSubmatch(body)
		if m == nil {
			t.Fatalf("%s declares no RpcCallEventC", what)
		}
		// Every field, pointers included: structFieldRe skips pointer
		// fields, and this struct has two.
		var out []string
		for _, f := range strings.Split(m[1], ";") {
			if f = whitespaceRe.ReplaceAllString(strings.TrimSpace(f), " "); f != "" {
				out = append(out, strings.ReplaceAll(f, " *", "*"))
			}
		}
		return out
	}
	h, g := fields(header, "net_rpc.h", true), fields(preamble, "go/mesh_rpc_typed.go", false)
	if len(h) != 12 || strings.Join(h, ";") != strings.Join(g, ";") {
		t.Errorf("RpcCallEventC fields differ:\n  net_rpc.h:             %v\n  go/mesh_rpc_typed.go:  %v", h, g)
	}
	consts := parseHeader(t, "../net/crates/net/include/net_rpc.h").consts
	enumRe := regexp.MustCompile(`(NET_RPC_(?:STATUS|DIRECTION)_\w+)_C\s*=\s*(\d+)`)
	seen := 0
	for _, m := range enumRe.FindAllStringSubmatch(string(preamble), -1) {
		seen++
		if got, ok := consts[m[1]]; !ok || got != m[2] {
			t.Errorf("Go's %s_C = %s, net_rpc.h's %s = %q (declared: %v)", m[1], m[2], m[1], got, ok)
		}
	}
	if seen != 6 {
		t.Errorf("found %d NET_RPC_STATUS/DIRECTION discriminants in the Go preamble, want 6", seen)
	}
}

// TestABIStabilityMeshDbPayloadKindsMatchRust pins the envelope kinds of
// net_meshdb_decode_payload_json_as (net_meshdb.h) to the Rust constants in
// meshdb-ffi, and the declaration to its Rust signature's arity. The kind is
// how a C caller decodes a composite row without guessing: the envelopes
// carry no tag, and some byte strings are valid as more than one of them.
func TestABIStabilityMeshDbPayloadKindsMatchRust(t *testing.T) {
	requireCrateTree(t)
	src, err := os.ReadFile("../net/crates/net/bindings/go/meshdb-ffi/src/lib.rs")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`(?m)^pub const (NET_MESHDB_PAYLOAD_\w+): c_int = (-?\d+);`)
	rust := map[string]string{}
	for _, m := range re.FindAllStringSubmatch(string(src), -1) {
		rust[m[1]] = m[2]
	}
	h := parseHeader(t, "../net/crates/net/include/net_meshdb.h")
	for _, name := range []string{
		"NET_MESHDB_PAYLOAD_AGGREGATE", "NET_MESHDB_PAYLOAD_JOINED", "NET_MESHDB_PAYLOAD_WINDOW",
	} {
		want, ok := rust[name]
		if !ok {
			t.Errorf("meshdb-ffi does not define %s", name)
			continue
		}
		if got, ok := h.consts[name]; !ok || got != want {
			t.Errorf("%s is %q in net_meshdb.h, %s in Rust", name, got, want)
		}
	}
	params, ok := h.fns["net_meshdb_decode_payload_json_as"]
	if !ok {
		t.Fatal("net_meshdb.h does not declare net_meshdb_decode_payload_json_as")
	}
	if n := len(strings.Split(params, ",")); n != 3 {
		t.Errorf("net_meshdb_decode_payload_json_as declares %d parameters (%s), Rust takes 3", n, params)
	}
	if !strings.Contains(string(src), "pub unsafe extern \"C\" fn net_meshdb_decode_payload_json_as(\n    kind: c_int,\n    payload: *const u8,\n    payload_len: usize,\n)") {
		t.Error("meshdb-ffi's net_meshdb_decode_payload_json_as is not (kind: c_int, payload: *const u8, payload_len: usize)")
	}
}

// TestABIStabilityWriteTokenCarriesTheChannel pins the channel-bound token
// surface: both waits take (origin, channel, seq) plus the timeout, the
// channel accessors exist with the Rust arity, and -160 is ErrWrongChannel.
// -160 is pinned as unused by every other surface: the first choice, -109,
// is NET_ERR_MESH_STREAM_OCCUPIED in the shared enum (cubic, #1167).
//
// Before, a token was (origin, seq), and a Tasks token could be satisfied
// by Memories' unrelated numbering.
func TestABIStabilityWriteTokenCarriesTheChannel(t *testing.T) {
	requireCrateTree(t)
	src, err := os.ReadFile("../net/crates/net/src/ffi/cortex.rs")
	if err != nil {
		t.Fatal(err)
	}
	h := parseHeader(t, "net_cortex.h")
	for name, want := range map[string]int{
		"net_tasks_wait_for_token":    5,
		"net_memories_wait_for_token": 5,
		"net_tasks_channel_hash":      2,
		"net_memories_channel_hash":   2,
	} {
		params, ok := h.fns[name]
		if !ok {
			t.Errorf("%s is not declared in go/net_cortex.h", name)
			continue
		}
		if got := strings.Count(params, ",") + 1; got != want {
			t.Errorf("%s: header declares %d parameters, want %d", name, got, want)
		}
		def := regexp.MustCompile(`pub unsafe extern "C" fn ` + name + `\(([^)]*)\)`).FindStringSubmatch(string(src))
		if def == nil {
			t.Errorf("%s is not defined in src/ffi/cortex.rs", name)
			continue
		}
		got := 0
		for _, p := range strings.Split(def[1], ",") {
			if strings.TrimSpace(p) != "" {
				got++
			}
		}
		if got != want {
			t.Errorf("%s: Rust takes %d parameters, want %d", name, got, want)
		}
	}
	if !strings.Contains(string(src), "pub(crate) const NET_ERR_WRONG_CHANNEL: c_int = -160;") {
		t.Error("NET_ERR_WRONG_CHANNEL is no longer -160 in src/ffi/cortex.rs")
	}
	if err := tokenErrorFromInt(-160); !errors.Is(err, ErrWrongChannel) {
		t.Errorf("code -160 maps to %v, want ErrWrongChannel", err)
	}
	// The mesh surface's -109 must not read as a wrong channel.
	if err := tokenErrorFromInt(-109); errors.Is(err, ErrWrongChannel) {
		t.Error("code -109 (NET_ERR_MESH_STREAM_OCCUPIED) maps to ErrWrongChannel")
	}
	// net_cortex.h declares the code by name (the C SDK audit requires every
	// returned code to be declared), and no other constant in a shared
	// header may also be -160.
	if got := parseHeader(t, "net_cortex.h").consts["NET_ERR_WRONG_CHANNEL"]; got != "-160" {
		t.Errorf("go/net_cortex.h declares NET_ERR_WRONG_CHANNEL as %q, want -160", got)
	}
	for _, hdr := range []string{"net.h", "net_cortex.h"} {
		for name, value := range parseHeader(t, hdr).consts {
			if value == "-160" && name != "NET_ERR_WRONG_CHANNEL" {
				t.Errorf("%s defines %s = -160, colliding with NET_ERR_WRONG_CHANNEL", hdr, name)
			}
		}
	}
	// No Rust FFI source may define -160 either, except the one constant.
	// Every .rs file under both trees is scanned, so a new or renamed file
	// cannot fall outside the check, and a missing tree fails the test
	// instead of passing it with nothing scanned.
	defines := regexp.MustCompile(`=\s*-160\s*;`)
	var found []string
	for _, root := range []string{"../net/crates/net/src/ffi", "../net/crates/net/bindings/go"} {
		scanned := 0
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() && d.Name() == "target" {
				return filepath.SkipDir
			}
			if d.IsDir() || filepath.Ext(path) != ".rs" {
				return nil
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			scanned++
			for range defines.FindAllIndex(body, -1) {
				found = append(found, filepath.ToSlash(path))
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scanning %s: %v", root, err)
		}
		if scanned == 0 {
			t.Fatalf("scanned no .rs files under %s", root)
		}
	}
	if want := []string{"../net/crates/net/src/ffi/cortex.rs"}; strings.Join(found, ",") != strings.Join(want, ",") {
		t.Errorf("-160 is defined at %v; only NET_ERR_WRONG_CHANNEL in src/ffi/cortex.rs may", found)
	}
}

// TestABIStabilityAggregatorPreambleMatchesCanonicalHeader pins the
// aggregator surface Go declares in its own cgo preamble
// (go/aggregator.go) to the canonical include/net.h. No mirror header
// covers this surface, so this is where a drift between the two would
// surface (AGGREGATOR_MULTI_HOST_PLAN.md Q4 added fold.query.v2 here).
//
//   - Every function the preamble declares has net.h's parameters and
//     return type, and the fold.query.v2 calls are declared.
//   - Every NET_REGISTRY_* constant the preamble defines has net.h's value.
//   - The Go-side int32 mirrors equal those values.
//   - Every NET_REGISTRY_ERR_* in net.h maps to a named kind on the
//     fold-query or the registry surface, never the unknown-N fallback.
//
// unknownCodeKind is the forward-compat fallback kind, `unknown-<code>`.
var unknownCodeKind = regexp.MustCompile(`^unknown-\d+$`)

// TestABIStabilityViewSurfaceMatchesRust pins the declarative-view surface
// (the net_view_* family) three ways: every symbol is declared in
// go/net_cortex.h, defined in src/ffi/cortex.rs with the same number of
// parameters, and listed in both export baselines. cgo checks only the
// header, so a Rust parameter added or dropped would link and then read
// garbage; and a symbol missing from a baseline fails the export check
// only on the lane that builds that flavour.
func TestABIStabilityViewSurfaceMatchesRust(t *testing.T) {
	requireCrateTree(t)
	src, err := os.ReadFile("../net/crates/net/src/ffi/cortex.rs")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{
		"net_view_adapter_open":               7,
		"net_view_adapter_open_from_snapshot": 11,
		"net_view_adapter_close":              1,
		"net_view_adapter_free":               1,
		"net_view_channel_hash":               2,
		"net_view_is_running":                 1,
		"net_view_ingest":                     3,
		"net_view_get":                        4,
		"net_view_list":                       4,
		"net_view_count":                      2,
		"net_view_stats":                      3,
		"net_view_config_json":                3,
		"net_view_snapshot":                   5,
		"net_view_free_snapshot":              2,
		"net_view_wait_for_seq":               3,
		"net_view_wait_for_token":             5,
		"net_view_watch":                      3,
		"net_view_watch_next":                 4,
		"net_view_watch_free":                 1,
	}
	h := parseHeader(t, "net_cortex.h")
	declared := 0
	for name := range h.fns {
		if strings.HasPrefix(name, "net_view_") {
			declared++
			if _, ok := want[name]; !ok {
				t.Errorf("%s is declared in go/net_cortex.h but not pinned here", name)
			}
		}
	}
	if declared != len(want) {
		t.Errorf("go/net_cortex.h declares %d net_view_* functions, the pin table has %d", declared, len(want))
	}
	baselines := map[string]string{}
	for _, name := range []string{"exports.baseline", "exports.shipped.baseline"} {
		data, err := os.ReadFile("../net/crates/net/bindings/go/net-ffi/" + name)
		if err != nil {
			t.Fatal(err)
		}
		baselines[name] = "\n" + strings.ReplaceAll(string(data), "\r\n", "\n")
	}
	for name, arity := range want {
		params, ok := h.fns[name]
		if !ok {
			t.Errorf("%s is not declared in go/net_cortex.h", name)
			continue
		}
		if got := strings.Count(params, ",") + 1; got != arity {
			t.Errorf("%s: header declares %d parameters, want %d", name, got, arity)
		}
		def := regexp.MustCompile(`pub unsafe extern "C" fn ` + name + `\(([^)]*)\)\s*(?:->\s*([^{]+?))?\s*\{`).FindStringSubmatch(string(src))
		if def == nil {
			t.Errorf("%s is not defined in src/ffi/cortex.rs", name)
			continue
		}
		var rustTypes []string
		for _, p := range strings.Split(def[1], ",") {
			if p = strings.TrimSpace(p); p != "" {
				colon := strings.Index(p, ":")
				rustTypes = append(rustTypes, viewRustTypeToC(t, name, strings.TrimSpace(p[colon+1:])))
			}
		}
		if len(rustTypes) != arity {
			t.Errorf("%s: Rust definition takes %d parameters, want %d", name, len(rustTypes), arity)
		}
		// Types, not just counts: cgo reads the header, so a width or
		// pointer-depth change on either side links and then misreads.
		var headerTypes []string
		for _, p := range strings.Split(params, ",") {
			headerTypes = append(headerTypes, viewHeaderParamType(p))
		}
		if strings.Join(rustTypes, ", ") != strings.Join(headerTypes, ", ") {
			t.Errorf("%s parameter types differ:\n  rust:   (%s)\n  header: (%s)",
				name, strings.Join(rustTypes, ", "), strings.Join(headerTypes, ", "))
		}
		rustRet := "void"
		if r := strings.TrimSpace(def[2]); r != "" {
			rustRet = viewRustTypeToC(t, name, r)
		}
		if headerRet := strings.Join(strings.Fields(h.rets[name]), " "); headerRet != rustRet {
			t.Errorf("%s return type differs: rust %q, header %q", name, rustRet, headerRet)
		}
		for file, text := range baselines {
			if !strings.Contains(text, "\n"+name+"\n") {
				t.Errorf("%s is not listed in %s", name, file)
			}
		}
	}
}

// viewRustTypeToC spells a Rust FFI parameter or return type the way
// net_cortex.h does, for the view surface's types.
func viewRustTypeToC(t *testing.T, fn, rust string) string {
	t.Helper()
	base := map[string]string{
		"u8": "uint8_t", "u32": "uint32_t", "u64": "uint64_t", "usize": "size_t",
		"c_int": "int", "c_char": "char",
		"RedexHandle":       "net_redex_t",
		"ViewAdapterHandle": "net_view_adapter_t",
		"ViewWatchHandle":   "net_view_watch_t",
	}
	stars, innerConst := 0, false
	for {
		switch {
		case strings.HasPrefix(rust, "*mut "):
			rust, stars, innerConst = strings.TrimSpace(rust[5:]), stars+1, false
			continue
		case strings.HasPrefix(rust, "*const "):
			rust, stars, innerConst = strings.TrimSpace(rust[7:]), stars+1, true
			continue
		}
		break
	}
	c, ok := base[rust]
	if !ok {
		t.Fatalf("%s: no C spelling for Rust type %q; add it to viewRustTypeToC", fn, rust)
	}
	if innerConst {
		c = "const " + c
	}
	return c + strings.Repeat("*", stars)
}

// viewHeaderParamType drops the parameter name from one header
// parameter ("const char* channel" -> "const char*").
func viewHeaderParamType(param string) string {
	fields := strings.Fields(strings.TrimSpace(param))
	if len(fields) < 2 {
		return strings.Join(fields, " ")
	}
	typ := strings.Join(fields[:len(fields)-1], " ")
	name := fields[len(fields)-1]
	// "char **out" style: stars written against the name belong to the type.
	for strings.HasPrefix(name, "*") {
		typ, name = typ+"*", name[1:]
	}
	return strings.ReplaceAll(typ, " *", "*")
}

func TestABIStabilityAggregatorPreambleMatchesCanonicalHeader(t *testing.T) {
	requireCrateTree(t)
	canonical := parseHeader(t, "../net/crates/net/include/net.h")

	// The preamble is the block comment directly above `import "C"`;
	// parseHeader strips comments, so lift it into a file of its own.
	src, err := os.ReadFile("aggregator.go")
	if err != nil {
		t.Fatalf("read aggregator.go: %v", err)
	}
	m := regexp.MustCompile(`(?s)/\*(.*?)\*/\s*import "C"`).FindSubmatch(src)
	if m == nil {
		t.Fatal("no cgo preamble found in aggregator.go")
	}
	tmp := filepath.Join(t.TempDir(), "aggregator_preamble.h")
	if err := os.WriteFile(tmp, m[1], fs.FileMode(0o600)); err != nil {
		t.Fatalf("write preamble: %v", err)
	}
	preamble := parseHeader(t, tmp)

	if len(preamble.fns) == 0 {
		t.Fatal("parsed no functions from the aggregator preamble")
	}
	for _, name := range []string{
		"net_fold_query_client_query_group_latest",
		"net_fold_query_client_query_group_summarize_now",
	} {
		if _, ok := preamble.fns[name]; !ok {
			t.Errorf("the aggregator preamble does not declare %s", name)
		}
	}
	for name, params := range preamble.fns {
		want, ok := canonical.fns[name]
		if !ok {
			t.Errorf("%s is declared in the Go preamble but not in include/net.h", name)
			continue
		}
		if params != want {
			t.Errorf("%s parameters differ:\n  net.h:    (%s)\n  preamble: (%s)", name, want, params)
		}
		if w, g := canonical.rets[name], preamble.rets[name]; w != g {
			t.Errorf("%s return type differs: net.h %q, preamble %q", name, w, g)
		}
	}

	goValues := map[string]int32{
		"NET_REGISTRY_OK":                       netRegistryOk,
		"NET_REGISTRY_ERR_TRANSPORT":            netRegistryErrTransport,
		"NET_REGISTRY_ERR_CODEC":                netRegistryErrCodec,
		"NET_REGISTRY_ERR_UNKNOWN_TEMPLATE":     netRegistryErrUnknownTemplate,
		"NET_REGISTRY_ERR_DUPLICATE_GROUP_NAME": netRegistryErrDuplicateGroupName,
		"NET_REGISTRY_ERR_SPAWN_REJECTED":       netRegistryErrSpawnRejected,
		"NET_REGISTRY_ERR_SPAWN_NOT_SUPPORTED":  netRegistryErrSpawnNotSupported,
		"NET_REGISTRY_ERR_UNKNOWN_KIND":         netRegistryErrUnknownKind,
		"NET_REGISTRY_ERR_UNKNOWN_GROUP":        netRegistryErrUnknownGroup,
		"NET_REGISTRY_ERR_SCALE_REJECTED":       netRegistryErrScaleRejected,
		"NET_REGISTRY_ERR_SCALE_NOT_SUPPORTED":  netRegistryErrScaleNotSupported,
		"NET_REGISTRY_ERR_UNAUTHORIZED":         netRegistryErrUnauthorized,
		"NET_REGISTRY_ERR_SERVER_TOO_OLD":       netRegistryErrServerTooOld,
		"NET_REGISTRY_ERR_INVALID_ARGS":         netRegistryErrInvalidArgs,
	}
	for name, raw := range preamble.consts {
		if !strings.HasPrefix(name, "NET_REGISTRY_") {
			continue
		}
		if want := canonical.consts[name]; raw != want {
			t.Errorf("%s = %s in the preamble but %s in net.h", name, raw, want)
		}
	}
	for name, raw := range canonical.consts {
		if !strings.HasPrefix(name, "NET_REGISTRY_") {
			continue
		}
		code, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("%s = %q is not an integer", name, raw)
		}
		goValue, ok := goValues[name]
		if !ok {
			t.Errorf("%s (%d) has no Go-side mirror; add it to aggregator.go and this table", name, code)
			continue
		}
		if int32(code) != goValue {
			t.Errorf("%s: net.h %d, Go %d", name, code, goValue)
		}
		if name == "NET_REGISTRY_OK" {
			continue
		}
		// The fallback is `unknown-<code>`; real kinds such as
		// `unknown-template` also start with "unknown-".
		fold := foldQueryErrFromKind(int32(code), "")
		reg := registryErrFromKind(int32(code), "")
		if unknownCodeKind.MatchString(string(fold.Kind)) && unknownCodeKind.MatchString(string(reg.Kind)) {
			t.Errorf("%s (%d) maps to no named kind on either surface", name, code)
		}
	}
}
