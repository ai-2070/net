package net

// The limits of MeshConfig cross to the core as JSON. The core refuses an
// unknown key inside the two nested sets, so a misspelled tag here would fail
// every node that sets a limit; and a zero that means "default" must not be
// sent, while one that means zero must.

import (
	"encoding/json"
	"strings"
	"testing"
)

func limitsConfig() MeshConfig {
	zero, percent := uint64(0), uint8(0)
	return MeshConfig{
		BindAddr:            "127.0.0.1:0",
		PskHex:              strings.Repeat("42", 32),
		InboundQueueBytes:   1_000_000,
		ProtectedCallLimits: &ProtectedCallLimits{MaxActivePerCaller: 77},
		AdmissionReplay: &AdmissionReplayLimits{
			MaxEntriesPerCaller:  99,
			OwnerReservedEntries: &zero,
			FairShareFromPercent: &percent,
		},
	}
}

func TestMeshLimitsJSON(t *testing.T) {
	encoded, err := json.Marshal(limitsConfig())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"inbound_queue_bytes":1000000`,
		`"protected_call_limits":{"max_active_per_caller":77}`,
		`"admission_replay":{"max_entries_per_caller":99,"owner_reserved_entries":0,"fair_share_from_percent":0}`,
	} {
		if !strings.Contains(string(encoded), want) {
			t.Errorf("%s\nlacks %s", encoded, want)
		}
	}
	encoded, err = json.Marshal(MeshConfig{BindAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	for _, absent := range []string{"inbound_queue_bytes", "protected_call_limits", "admission_replay"} {
		if strings.Contains(string(encoded), absent) {
			t.Errorf("%s\nsends an unset %s", encoded, absent)
		}
	}
}

func TestMeshLimitsReachTheNode(t *testing.T) {
	node, err := NewMeshNode(limitsConfig())
	if err != nil {
		t.Fatal(err)
	}
	node.Shutdown()

	bad := limitsConfig()
	bad.AdmissionReplay.MaxEntries = 10
	if node, err := NewMeshNode(bad); err == nil {
		node.Shutdown()
		t.Fatal("a replay guard smaller than one caller's share was accepted")
	}
}
