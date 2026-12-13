package net

import "testing"

// The batch counter shipped as `BatchesDispathed`. The correctly spelled
// field now carries the JSON; the old name is a deprecated alias Net.Stats
// keeps in step, so code written against either reads the same number.
func TestStatsCarriesBothSpellingsOfBatchesDispatched(t *testing.T) {
	stats, err := parseStats([]byte(
		`{"events_ingested":7,"events_dropped":2,"batches_dispatched":5}`))
	if err != nil {
		t.Fatalf("parseStats: %v", err)
	}
	if stats.EventsIngested != 7 || stats.EventsDropped != 2 {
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

func TestStatsRejectsMalformedJSON(t *testing.T) {
	if _, err := parseStats([]byte("{")); err == nil {
		t.Fatal("parseStats accepted malformed JSON")
	}
}
