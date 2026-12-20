package net

import (
	"encoding/json"
	"testing"
)

// The batch counter shipped as `BatchesDispathed`. The correctly spelled
// field now carries the JSON; the old name is a deprecated alias Net.Stats
// keeps in step, so code written against either reads the same number.
func TestStatsCarriesBothSpellingsOfBatchesDispatched(t *testing.T) {
	stats, err := parseStats([]byte(
		`{"events_ingested":7,"events_dropped":2,"events_evicted":3,"batches_dispatched":5}`))
	if err != nil {
		t.Fatalf("parseStats: %v", err)
	}
	if stats.EventsIngested != 7 || stats.EventsDropped != 2 || stats.EventsEvicted != 3 {
		t.Fatalf("counters = %+v", stats)
	}
	if stats.BatchesDispatched != 5 {
		t.Fatalf("BatchesDispatched = %d, want 5", stats.BatchesDispatched)
	}
	if stats.BatchesDispathed != stats.BatchesDispatched {
		t.Fatalf("deprecated alias = %d, want %d",
			stats.BatchesDispathed, stats.BatchesDispatched)
	}
}

// Code outside the binding that unmarshals stats JSON straight into Stats
// (a cached snapshot, a metrics relay) must see the counter under the old
// name too, not only callers going through Net.Stats.
func TestStatsUnmarshalFillsTheDeprecatedAlias(t *testing.T) {
	var stats Stats
	if err := json.Unmarshal([]byte(`{"batches_dispatched":9}`), &stats); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if stats.BatchesDispatched != 9 || stats.BatchesDispathed != 9 {
		t.Fatalf("after Unmarshal: BatchesDispatched = %d, BatchesDispathed = %d; want 9 and 9",
			stats.BatchesDispatched, stats.BatchesDispathed)
	}
}

// Before the rename, a Stats filled in through BatchesDispathed encoded the
// counter under `batches_dispatched`. It still must, by value and through a
// pointer, and the result must decode back to the same counter.
func TestStatsMarshalKeepsACounterSetThroughTheDeprecatedAlias(t *testing.T) {
	legacy := Stats{EventsIngested: 3, BatchesDispathed: 4}
	for name, v := range map[string]any{"value": legacy, "pointer": &legacy} {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: Marshal: %v", name, err)
		}
		var fields map[string]uint64
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatalf("%s: decoding %s: %v", name, raw, err)
		}
		if fields["batches_dispatched"] != 4 {
			t.Fatalf("%s: Marshal = %s; want batches_dispatched 4", name, raw)
		}
		if _, leaked := fields["BatchesDispathed"]; leaked {
			t.Fatalf("%s: Marshal = %s; the deprecated alias must not get its own key", name, raw)
		}
		var back Stats
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatalf("%s: Unmarshal: %v", name, err)
		}
		if back.EventsIngested != 3 || back.BatchesDispatched != 4 || back.BatchesDispathed != 4 {
			t.Fatalf("%s: round trip = %+v", name, back)
		}
	}
}

// The correctly spelled field is the canonical one: when both are set and
// disagree, it is the one encoded.
func TestStatsMarshalPrefersTheCorrectSpelling(t *testing.T) {
	raw, err := json.Marshal(Stats{BatchesDispatched: 6, BatchesDispathed: 1})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var fields map[string]uint64
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decoding %s: %v", raw, err)
	}
	if fields["batches_dispatched"] != 6 {
		t.Fatalf("Marshal = %s; want batches_dispatched 6", raw)
	}
}

func TestStatsRejectsMalformedJSON(t *testing.T) {
	if _, err := parseStats([]byte("{")); err == nil {
		t.Fatal("parseStats accepted malformed JSON")
	}
}
