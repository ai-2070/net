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
