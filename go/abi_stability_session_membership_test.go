package net

// The session membership calls came with ABI 0x0004 of net_org.h. These pin
// the version this binding was written against, and that both calls reach the
// library and bring its refusal back.

import (
	"strings"
	"testing"
)

func TestSessionMembershipABI(t *testing.T) {
	if orgABIVersion != 0x0004 {
		t.Fatalf("orgABIVersion = 0x%04x, want 0x0004", orgABIVersion)
	}
	if err := SetSessionMembership(nil, SessionMembership{}); err == nil {
		t.Fatal("SetSessionMembership took a nil node")
	}
	if err := PresentMembership(nil, make([]byte, 156)); err == nil {
		t.Fatal("PresentMembership took a nil node")
	}

	node := newMeshForCaps(t)
	defer node.Shutdown()
	for _, policy := range []SessionMembership{
		{},
		{Partners: [][32]byte{{7}, {8}}},
		{Anyone: true},
	} {
		if err := SetSessionMembership(node, policy); err != nil {
			t.Fatalf("SetSessionMembership(%+v): %v", policy, err)
		}
	}
	for _, cert := range [][]byte{nil, make([]byte, 8)} {
		err := PresentMembership(node, cert)
		if err == nil {
			t.Fatalf("PresentMembership took %d bytes", len(cert))
		}
		if len(cert) > 0 && !strings.Contains(err.Error(), "membership certificate") {
			t.Fatalf("PresentMembership: %v", err)
		}
	}
}
