package net

// The nRPC service-description C ABI, as the Go binding declares it.
//
// `check-rpc-abi-parity.py` holds `include/net_rpc.h` to the Rust
// `extern "C"` functions. Nothing held the Go side to the header: each Go
// file declares the functions it calls in its own cgo preamble, and a
// preamble that drifts from the header still compiles. cgo then calls the
// function with the preamble's argument list, whatever the library expects.
//
// These tests parse both and require every function a preamble declares to
// have the header's signature: same return type, same parameter types, in
// the same order.

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

var (
	cBlockComment = regexp.MustCompile(`(?s)/\*.*?\*/`)
	cLineComment  = regexp.MustCompile(`//[^\n]*`)
	cPreprocessor = regexp.MustCompile(`(?m)^[ \t]*#[^\n]*$`)
	cDeclaration  = regexp.MustCompile(`(?s)([A-Za-z_][A-Za-z0-9_ \t\r\n\*]*?)\b(net_rpc_[a-z0-9_]+)\s*\(([^()]*)\)\s*;`)
	cWhitespace   = regexp.MustCompile(`\s+`)
	cParamName    = regexp.MustCompile(`^(.*[\s\*])[A-Za-z_][A-Za-z0-9_]*$`)
)

// cType normalizes a C type: one space between words, none before `*`.
func cType(s string) string {
	s = strings.TrimSpace(cWhitespace.ReplaceAllString(s, " "))
	s = strings.ReplaceAll(s, " *", "*")
	return strings.TrimPrefix(s, "extern ")
}

// cSignatures returns every `net_rpc_*` function declared in C text as
// `<return type>(<parameter types>)`, with parameter names dropped: a
// renamed parameter is not an ABI change, a retyped or reordered one is.
func cSignatures(text string) map[string]string {
	text = cLineComment.ReplaceAllString(cBlockComment.ReplaceAllString(text, ""), "")
	// A `#define` above a declaration is not part of its return type.
	text = cPreprocessor.ReplaceAllString(text, "")
	out := map[string]string{}
	for _, m := range cDeclaration.FindAllStringSubmatch(text, -1) {
		params := []string{}
		for _, param := range strings.Split(m[3], ",") {
			param = strings.TrimSpace(cWhitespace.ReplaceAllString(param, " "))
			if named := cParamName.FindStringSubmatch(param); named != nil {
				param = named[1]
			}
			params = append(params, cType(param))
		}
		out[m[2]] = cType(m[1]) + "(" + strings.Join(params, ", ") + ")"
	}
	return out
}

// cgoPreamble returns the C text above `import "C"` in a Go file.
func cgoPreamble(t *testing.T, file string) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	src, err := os.ReadFile(filepath.Join(filepath.Dir(thisFile), file))
	if err != nil {
		t.Fatalf("read %s: %v", file, err)
	}
	end := strings.Index(string(src), "*/\nimport \"C\"")
	if end < 0 {
		t.Fatalf("%s has no cgo preamble", file)
	}
	start := strings.LastIndex(string(src[:end]), "/*")
	return string(src[start+2 : end])
}

func rpcHeaderSignatures(t *testing.T) map[string]string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	header := filepath.Join(filepath.Dir(thisFile), "..", "net", "crates", "net", "include", "net_rpc.h")
	src, err := os.ReadFile(header)
	if err != nil {
		t.Fatalf("read header: %v", err)
	}
	signatures := cSignatures(string(src))
	if len(signatures) < 50 {
		t.Fatalf("found %d net_rpc_* declarations: the parse is not reading the header", len(signatures))
	}
	return signatures
}

// requirePreambleMatchesHeader checks that `file`'s cgo preamble declares
// each of `functions` with the header's signature.
func requirePreambleMatchesHeader(t *testing.T, file string, functions []string) {
	t.Helper()
	header := rpcHeaderSignatures(t)
	preamble := cSignatures(cgoPreamble(t, file))
	for _, name := range functions {
		want, inHeader := header[name]
		got, inPreamble := preamble[name]
		switch {
		case !inHeader:
			t.Errorf("%s: not declared in net_rpc.h", name)
		case !inPreamble:
			t.Errorf("%s: not declared in %s's cgo preamble", name, file)
		case got != want:
			t.Errorf("%s: %s declares\n    %s\nthe header declares\n    %s", name, file, got, want)
		}
	}
}

// The parser tells a changed type or order from a renamed parameter. If it
// could not, the comparisons below would pass on anything.
func TestCSignatureParserSeesTypesAndOrderNotNames(t *testing.T) {
	parse := func(decl string) string { return cSignatures(decl)["net_rpc_x"] }
	base := parse("extern int net_rpc_x(MeshRpcHandle* handle, const char* p, size_t n, char** out_err);")
	if base != "int(MeshRpcHandle*, const char*, size_t, char**)" {
		t.Fatalf("parsed %q", base)
	}
	same := []string{
		"int net_rpc_x(\n    MeshRpcHandle *h,\n    const char *ptr, size_t len, /* why */\n    char **err);",
		"int net_rpc_x(MeshRpcHandle* a, const char* b, size_t c, char** d); // trailing",
		"#define NET_RPC_Y 1\n\nint net_rpc_x(MeshRpcHandle* a, const char* b, size_t c, char** d);",
	}
	for _, decl := range same {
		if got := parse(decl); got != base {
			t.Errorf("a renamed or reflowed declaration parsed as %q, want %q", got, base)
		}
	}
	different := []string{
		"int net_rpc_x(const char* p, size_t n, char** out_err);",                          // dropped argument
		"int net_rpc_x(MeshRpcHandle* handle, size_t n, const char* p, char** out_err);",   // reordered
		"int net_rpc_x(MeshRpcHandle* handle, const char* p, uint32_t n, char** out_err);", // retyped
		"void net_rpc_x(MeshRpcHandle* handle, const char* p, size_t n, char** out_err);",  // return type
		"int net_rpc_x(MeshRpcHandle* handle, const char* p, size_t n, char* out_err);",    // pointer depth
	}
	for _, decl := range different {
		if got := parse(decl); got == base || got == "" {
			t.Errorf("%q parsed as %q, which is the base signature or nothing", decl, got)
		}
	}
}

// The seven description functions (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 5)
// as service_descriptor.go declares them.
func TestServiceDescriptionPreambleMatchesTheHeader(t *testing.T) {
	requirePreambleMatchesHeader(t, "service_descriptor.go", []string{
		"net_rpc_describe_service",
		"net_rpc_service_description_close",
		"net_rpc_service_description_free",
		"net_rpc_service_descriptor",
		"net_rpc_service_descriptors",
		"net_rpc_node_services",
		"net_rpc_service_schema_fingerprint",
		"net_rpc_response_free",
	})
}

// The seven validation functions (phase 8): the validator in
// service_validation.go, and the two validated serve calls in mesh_rpc.go.
func TestServiceValidationPreamblesMatchTheHeader(t *testing.T) {
	requirePreambleMatchesHeader(t, "service_validation.go", []string{
		"net_rpc_service_validator_compile",
		"net_rpc_service_validator_for",
		"net_rpc_service_validator_directions",
		"net_rpc_service_validator_check",
		"net_rpc_service_validator_free",
	})
	requirePreambleMatchesHeader(t, "mesh_rpc.go", []string{
		"net_rpc_serve_validated",
		"net_rpc_serve_streaming_validated",
		// The unchecked calls they extend, declared beside them.
		"net_rpc_serve",
		"net_rpc_serve_streaming",
	})
}

// The check directions and the two statuses are numbers three places have
// to agree on: the header, the Rust consts and this binding.
func TestServiceValidationConstantsMatchTheHeader(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	root := filepath.Join(filepath.Dir(thisFile), "..", "net", "crates", "net")
	read := func(parts ...string) string {
		src, err := os.ReadFile(filepath.Join(append([]string{root}, parts...)...))
		if err != nil {
			t.Fatalf("read %v: %v", parts, err)
		}
		return string(src)
	}
	header := read("include", "net_rpc.h")
	ffi := read("bindings", "go", "rpc-ffi", "src", "lib.rs")
	core := read("src", "adapter", "net", "behavior", "service_descriptor.rs")

	for _, c := range []struct {
		name string
		got  int
	}{
		{"NET_RPC_CHECK_REQUEST", checkRequest},
		{"NET_RPC_CHECK_REPLY", checkReply},
	} {
		define := regexp.MustCompile(`#define\s+` + c.name + `\s+(\d+)`).FindStringSubmatch(header)
		rust := regexp.MustCompile(`pub const ` + c.name + `: c_int = (\d+);`).FindStringSubmatch(ffi)
		if define == nil || rust == nil {
			t.Fatalf("%s: header define found %v, Rust const found %v", c.name, define != nil, rust != nil)
		}
		want := strings.TrimSpace(define[1])
		if rust[1] != want || want != strings.TrimSpace(strings.Split("0 1", " ")[c.got]) {
			t.Errorf("%s: header %s, Rust %s, Go %d", c.name, want, rust[1], c.got)
		}
	}

	for _, c := range []struct {
		name string
		got  uint16
		want string
	}{
		{"NRPC_SCHEMA_REQUEST_REJECTED", NrpcSchemaRequestRejected, "0x8002"},
		{"NRPC_SCHEMA_REPLY_INVALID", NrpcSchemaReplyInvalid, "0x8003"},
	} {
		rust := regexp.MustCompile(`pub const ` + c.name + `: u16 = (0x[0-9a-fA-F]+);`).FindStringSubmatch(core)
		if rust == nil || !strings.EqualFold(rust[1], c.want) {
			t.Errorf("%s: the core says %v, this test expects %s", c.name, rust, c.want)
		}
	}
	if NrpcSchemaRequestRejected != 0x8002 || NrpcSchemaReplyInvalid != 0x8003 {
		t.Errorf("Go statuses %#x / %#x, want 0x8002 / 0x8003", NrpcSchemaRequestRejected, NrpcSchemaReplyInvalid)
	}
	if !strings.Contains(core, `pub const SCHEMA_VIOLATION_MARKER: &str = "`+schemaViolationMarker+`";`) {
		t.Errorf("the core's violation marker is not %q", schemaViolationMarker)
	}
}
