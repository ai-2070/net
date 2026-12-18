// Describing an nRPC service through the Go binding, and reading the
// description from a peer (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 5). A real
// handshaken pair, plus the shared vectors every binding reads.

package net

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

const describedReply = `{"properties":{"summary":{"type":"string"}},"type":"object"}`

// waitForDescription re-announces from the provider until the caller holds a
// description of `service` that `want` accepts.
func waitForDescription(t *testing.T, caller *TypedMeshRpc, provider *MeshNode, service string, want func(AnnouncedService) bool) AnnouncedService {
	t.Helper()
	var found AnnouncedService
	pollUntil(t, 30*time.Second, "description of "+service,
		func() { _ = provider.AnnounceCapabilities(CapabilitySet{}) },
		func() (bool, string) {
			got, err := caller.Raw().ServiceDescriptor(provider.NodeID(), service)
			if err != nil {
				return false, err.Error()
			}
			if got == nil {
				return false, "not announced"
			}
			found = *got
			return want(found), fmt.Sprintf("%+v", found)
		})
	return found
}

func TestServiceDescriptorLive_APeerReadsWhatADiscoveredServiceReturns(t *testing.T) {
	_, provider, callerRpc, providerRpc := typedRpcPair(t)

	descriptor := ServiceDescriptor{OutputSchema: describedReply, Codec: "json", Contract: "2"}
	description, err := providerRpc.Raw().DescribeService("summarize", descriptor)
	if err != nil {
		t.Fatalf("DescribeService: %v", err)
	}
	if description.Service() != "summarize" {
		t.Fatalf("Service() = %q", description.Service())
	}
	serving, err := TypedServe[docEchoArgs, docEchoReply](providerRpc, "summarize",
		func(args docEchoArgs) (docEchoReply, error) { return docEchoReply{Echoed: args.Message}, nil })
	if err != nil {
		t.Fatalf("TypedServe: %v", err)
	}
	defer serving.Close()
	plain, err := TypedServe[docEchoArgs, docEchoReply](providerRpc, "plain",
		func(args docEchoArgs) (docEchoReply, error) { return docEchoReply{}, nil })
	if err != nil {
		t.Fatalf("TypedServe: %v", err)
	}
	defer plain.Close()

	found := waitForDescription(t, callerRpc, provider, "summarize",
		func(s AnnouncedService) bool { return s.OutputSchema != "" && s.Whole })
	if found.OutputSchema != describedReply || found.Codec != "json" || found.Contract != "2" {
		t.Fatalf("description = %+v", found)
	}
	fingerprint, err := ServiceSchemaFingerprint(descriptor)
	if err != nil {
		t.Fatalf("ServiceSchemaFingerprint: %v", err)
	}
	if found.Fingerprint != fingerprint || fingerprint == "" {
		t.Fatalf("fingerprint = %q, want %q", found.Fingerprint, fingerprint)
	}

	// A service that declares nothing is announced, with nothing declared.
	bare := waitForDescription(t, callerRpc, provider, "plain",
		func(AnnouncedService) bool { return true })
	if bare != (AnnouncedService{Whole: true}) {
		t.Fatalf("an undescribed service reads as %+v", bare)
	}
	// One the provider does not serve is not announced at all.
	absent, err := callerRpc.Raw().ServiceDescriptor(provider.NodeID(), "absent")
	if err != nil || absent != nil {
		t.Fatalf("absent = %+v, %v", absent, err)
	}

	providers, err := callerRpc.Raw().ServiceDescriptors("summarize")
	if err != nil {
		t.Fatalf("ServiceDescriptors: %v", err)
	}
	if len(providers) != 1 || providers[0].NodeID != provider.NodeID() || providers[0].Service != found {
		t.Fatalf("providers = %+v", providers)
	}
	services, err := callerRpc.Raw().NodeServices(provider.NodeID())
	if err != nil {
		t.Fatalf("NodeServices: %v", err)
	}
	names := map[string]bool{}
	for _, s := range services {
		names[s.Name] = true
	}
	if !names["plain"] || !names["summarize"] {
		t.Fatalf("services = %+v", services)
	}

	// Closing the description leaves the service announced by name.
	description.Close()
	description.Close() // idempotent
	after := waitForDescription(t, callerRpc, provider, "summarize",
		func(s AnnouncedService) bool { return s.Contract == "" })
	if after != (AnnouncedService{Whole: true}) {
		t.Fatalf("after close = %+v", after)
	}
}

func TestServiceDescriptor_WhatCannotBeAnnouncedIsRefused(t *testing.T) {
	_, _, _, providerRpc := typedRpcPair(t)
	raw := providerRpc.Raw()

	for name, tc := range map[string]struct {
		descriptor ServiceDescriptor
		want       string
	}{
		"not a schema": {ServiceDescriptor{OutputSchema: "not json"}, "output schema is not a JSON Schema"},
		"bad contract": {ServiceDescriptor{Contract: "TWO"}, "contract"},
	} {
		if _, err := raw.DescribeService("svc", tc.descriptor); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err = %v, want it to mention %q", name, err, tc.want)
		}
	}

	first, err := raw.DescribeService("svc", ServiceDescriptor{Contract: "1"})
	if err != nil {
		t.Fatalf("DescribeService: %v", err)
	}
	if _, err := raw.DescribeService("svc", ServiceDescriptor{Contract: "2"}); err == nil || !strings.Contains(err.Error(), "already described") {
		t.Fatalf("a second description: err = %v", err)
	}
	first.Close()
	second, err := raw.DescribeService("svc", ServiceDescriptor{Contract: "2"})
	if err != nil {
		t.Fatalf("free again: %v", err)
	}
	second.Close()
}

// The shared vectors: every binding must produce these fingerprints.
func TestServiceDescriptor_SharedVectors(t *testing.T) {
	raw, err := os.ReadFile("../net/crates/net/tests/cross_lang_capability/service_descriptor.json")
	if err != nil {
		t.Fatalf("read vectors: %v", err)
	}
	var fixture struct {
		Cases []struct {
			Name        string            `json:"name"`
			Descriptor  ServiceDescriptor `json:"descriptor"`
			Fingerprint *string           `json:"fingerprint"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("decode vectors: %v", err)
	}
	if len(fixture.Cases) < 5 {
		t.Fatalf("only %d cases", len(fixture.Cases))
	}
	for _, c := range fixture.Cases {
		got, err := ServiceSchemaFingerprint(c.Descriptor)
		if err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		want := ""
		if c.Fingerprint != nil {
			want = *c.Fingerprint
		}
		if got != want {
			t.Fatalf("%s: fingerprint = %q, want %q", c.Name, got, want)
		}
	}
}
