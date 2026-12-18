// Describing an nRPC service, and reading what a discovered service
// declares.
//
// A service announces its name and nothing else unless it is described. A
// description is the provider's claim: nothing checks a request or a reply
// against it.

package net

/*
#include <stdint.h>
#include <stdlib.h>

typedef struct MeshRpcHandle MeshRpcHandle;
typedef struct ServiceDescriptionC ServiceDescriptionC;

extern void net_rpc_response_free(uint8_t* ptr, size_t len);
extern int net_rpc_describe_service(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    const char* descriptor_json_ptr, size_t descriptor_json_len,
    ServiceDescriptionC** out_description,
    char** out_err
);
extern void net_rpc_service_description_close(ServiceDescriptionC* description);
extern void net_rpc_service_description_free(ServiceDescriptionC* description);
extern int net_rpc_service_descriptor(
    MeshRpcHandle* handle,
    uint64_t node_id,
    const char* service_ptr, size_t service_len,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err
);
extern int net_rpc_service_descriptors(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err
);
extern int net_rpc_node_services(
    MeshRpcHandle* handle,
    uint64_t node_id,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err
);
extern int net_rpc_service_schema_fingerprint(
    const char* descriptor_json_ptr, size_t descriptor_json_len,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err
);
*/
import "C"

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strconv"
	"sync/atomic"
	"unsafe"
)

// ServiceDescriptor is what a service declares about itself. Every field is
// optional: a zero field is undeclared, and a service that declares nothing
// is announced by name alone.
type ServiceDescriptor struct {
	// InputSchema is the JSON Schema of the request body, as text.
	InputSchema string `json:"input_schema,omitempty"`
	// OutputSchema is the JSON Schema of the response body, as text. For a
	// streaming service it describes one item, not the stream.
	OutputSchema string `json:"output_schema,omitempty"`
	// Codec is the codec the bodies travel in ("json", "raw", ...). A JSON
	// Schema describes the JSON form of a value, so a caller needs this to
	// know whether the schema is what it will see on the wire.
	Codec string `json:"codec,omitempty"`
	// Contract is a version of the service's contract, chosen by the
	// provider: 1 to 64 of a-z, 0-9, '.', '_' and '-'. It is the selector
	// to use when providers are written in more than one language, whose
	// derived schemas (and so fingerprints) differ even when their types
	// agree.
	Contract string `json:"contract,omitempty"`
}

// AnnouncedService is what a provider announced about one of its services.
// A zero field is one the provider did not declare.
type AnnouncedService struct {
	InputSchema  string `json:"input_schema,omitempty"`
	OutputSchema string `json:"output_schema,omitempty"`
	Codec        string `json:"codec,omitempty"`
	Contract     string `json:"contract,omitempty"`
	// Fingerprint is the schema fingerprint the provider announced.
	Fingerprint string `json:"fingerprint,omitempty"`
	// Whole reports whether the announced fingerprint is the one the
	// announced schemas and codec produce. False means the announcement is
	// inconsistent, or that part of it has not arrived yet: schemas travel
	// apart from the service's own entry.
	Whole bool `json:"whole"`
}

// ProviderService is one provider's description of a service.
type ProviderService struct {
	NodeID  uint64
	Service AnnouncedService
}

// NamedService is one of a node's services.
type NamedService struct {
	Name    string           `json:"name"`
	Service AnnouncedService `json:"service"`
}

// ServiceDescription is a service's description, for as long as it is not
// closed. Close it to withdraw the description; the service keeps running,
// announced by name alone.
type ServiceDescription struct {
	handle  *C.ServiceDescriptionC
	service string
	closed  atomic.Bool
}

// Service returns the service described.
func (d *ServiceDescription) Service() string { return d.service }

// Close withdraws the description and releases the C handle. Idempotent.
func (d *ServiceDescription) Close() {
	if d.closed.Swap(true) {
		return
	}
	runtime.SetFinalizer(d, nil)
	C.net_rpc_service_description_close(d.handle)
	C.net_rpc_service_description_free(d.handle)
	d.handle = nil
}

func (d *ServiceDescription) finalize() { d.Close() }

// DescribeService declares what `service` says about itself: its request
// and response schemas, its codec and a contract version. A peer that
// discovers the service can then read them without sharing this provider's
// types.
//
// The description is announced while the service is served publicly and the
// returned handle is open. Describing and serving are independent, and
// either may come first.
//
// It fails, keeping nothing, when the description is malformed or over a
// limit, the service is already described, or this node's announcement with
// it would be refused.
func (r *MeshRpc) DescribeService(service string, descriptor ServiceDescriptor) (*ServiceDescription, error) {
	encoded, err := json.Marshal(descriptor)
	if err != nil {
		return nil, fmt.Errorf("describe service: %w", err)
	}
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	cDescriptor := stringToCBytes(string(encoded))
	defer C.free(cDescriptor.ptr)

	var handle *C.ServiceDescriptionC
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		code = C.net_rpc_describe_service(
			(*C.MeshRpcHandle)(unsafe.Pointer(h)),
			(*C.char)(cService.ptr), cService.len,
			(*C.char)(cDescriptor.ptr), cDescriptor.len,
			&handle,
			&outErr,
		)
	}); err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, fmt.Errorf("%s", readCError(outErr))
	}
	description := &ServiceDescription{handle: handle, service: service}
	runtime.SetFinalizer(description, (*ServiceDescription).finalize)
	return description, nil
}

// ServiceDescriptor returns what `nodeID` announces about its `service`, or
// nil when it is not known to announce the service at all. A service
// announced with no description has every field zero.
//
// It is a claim, not a guarantee: validate what a provider actually sends.
func (r *MeshRpc) ServiceDescriptor(nodeID uint64, service string) (*AnnouncedService, error) {
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	body, err := r.readServiceJSON(func(h *C.MeshRpcHandle, outPtr **C.uint8_t, outLen *C.size_t, outErr **C.char) C.int {
		return C.net_rpc_service_descriptor(h, C.uint64_t(nodeID),
			(*C.char)(cService.ptr), cService.len, outPtr, outLen, outErr)
	})
	if err != nil || body == nil {
		return nil, err
	}
	var announced AnnouncedService
	if err := json.Unmarshal(body, &announced); err != nil {
		return nil, fmt.Errorf("service descriptor: %w", err)
	}
	return &announced, nil
}

// ServiceDescriptors returns what each provider of `service` announces
// about it, by node id. Providers that disagree are reported as they are,
// never merged.
func (r *MeshRpc) ServiceDescriptors(service string) ([]ProviderService, error) {
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	body, err := r.readServiceJSON(func(h *C.MeshRpcHandle, outPtr **C.uint8_t, outLen *C.size_t, outErr **C.char) C.int {
		return C.net_rpc_service_descriptors(h,
			(*C.char)(cService.ptr), cService.len, outPtr, outLen, outErr)
	})
	if err != nil {
		return nil, err
	}
	// The node id crosses as a decimal string: not every JSON reader holds
	// 64 bits in a number.
	var wire []struct {
		NodeID  string           `json:"node_id"`
		Service AnnouncedService `json:"service"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("service descriptors: %w", err)
	}
	out := make([]ProviderService, 0, len(wire))
	for _, w := range wire {
		id, err := strconv.ParseUint(w.NodeID, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("service descriptors: node id %q: %w", w.NodeID, err)
		}
		out = append(out, ProviderService{NodeID: id, Service: w.Service})
	}
	return out, nil
}

// NodeServices returns every service `nodeID` announces, by name, with what
// each declares.
func (r *MeshRpc) NodeServices(nodeID uint64) ([]NamedService, error) {
	body, err := r.readServiceJSON(func(h *C.MeshRpcHandle, outPtr **C.uint8_t, outLen *C.size_t, outErr **C.char) C.int {
		return C.net_rpc_node_services(h, C.uint64_t(nodeID), outPtr, outLen, outErr)
	})
	if err != nil {
		return nil, err
	}
	out := []NamedService{}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("node services: %w", err)
	}
	return out, nil
}

// ServiceSchemaFingerprint returns the schema fingerprint of `descriptor`:
// what a provider declaring it announces, and what a caller can select
// providers on. It is "" when the descriptor declares neither a schema nor
// a codec. Whitespace and key order in the schema text do not change it,
// and the contract is not part of it.
func ServiceSchemaFingerprint(descriptor ServiceDescriptor) (string, error) {
	encoded, err := json.Marshal(descriptor)
	if err != nil {
		return "", fmt.Errorf("service schema fingerprint: %w", err)
	}
	cDescriptor := stringToCBytes(string(encoded))
	defer C.free(cDescriptor.ptr)
	var outPtr *C.uint8_t
	var outLen C.size_t
	var outErr *C.char
	code := C.net_rpc_service_schema_fingerprint(
		(*C.char)(cDescriptor.ptr), cDescriptor.len, &outPtr, &outLen, &outErr)
	if code != 0 {
		return "", fmt.Errorf("%s", readCError(outErr))
	}
	if outPtr == nil || outLen == 0 {
		return "", nil
	}
	defer C.net_rpc_response_free(outPtr, outLen)
	return C.GoStringN((*C.char)(unsafe.Pointer(outPtr)), C.int(outLen)), nil
}

// readServiceJSON runs one of the JSON-returning calls and copies its body
// out. A nil body with a nil error means the call had nothing to return.
func (r *MeshRpc) readServiceJSON(call func(h *C.MeshRpcHandle, outPtr **C.uint8_t, outLen *C.size_t, outErr **C.char) C.int) ([]byte, error) {
	var outPtr *C.uint8_t
	var outLen C.size_t
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		code = call((*C.MeshRpcHandle)(unsafe.Pointer(h)), &outPtr, &outLen, &outErr)
	}); err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, parseRpcError(readCError(outErr))
	}
	if outPtr == nil || outLen == 0 {
		return nil, nil
	}
	defer C.net_rpc_response_free(outPtr, outLen)
	return C.GoBytes(unsafe.Pointer(outPtr), C.int(outLen)), nil
}
