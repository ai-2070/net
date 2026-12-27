package net

// The session membership calls came with ABI 0x0004 of net_org.h. This pins
// the version this binding was written against, and that the call reaches the
// library.

import "testing"

func TestSessionMembershipABI(t *testing.T) {
	if orgABIVersion != 0x0004 {
		t.Fatalf("orgABIVersion = 0x%04x, want 0x0004", orgABIVersion)
	}
	if err := SetSessionMembership(nil, SessionMembership{}); err == nil {
		t.Fatal("SetSessionMembership took a nil node")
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
}
