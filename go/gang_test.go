// Coverage for the gang-claim scheduler calls the docs page shows
// (web/src/content/docs/guides/gang-scheduler.md): PublishIslandTopology
// (+ IslandRecord), MatchIslands (+ GangCriteria), ClaimIsland and
// ReleaseIsland — with the page's exact record and criteria values.

package net

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// The page's island record: an 8-unit NVLink domain with a warm model.
func docIslandRecord(load float32) IslandRecord {
	return IslandRecord{
		ID:           0xD0,
		Units:        []uint32{0, 1, 2, 3, 4, 5, 6, 7},
		Capabilities: []string{"model:a1"}, // resident tags
		Load:         load,
		P50LatencyUs: 800,
	}
}

// The page's criteria: an h100 host, the whole 8-unit domain, live load and
// p50 limits, least-loaded first.
func docGangCriteria() GangCriteria {
	maxLoad := float32(0.7) // live load, 0.0..=1.0
	maxP50 := uint32(2_000)
	return GangCriteria{
		TagsAll:         []string{"gpu:h100"},
		MinUnits:        8, // the whole NVLink domain
		MaxLoad:         &maxLoad,
		MaxP50LatencyUs: &maxP50,
		Selection:       "least_loaded",
	}
}

func untilUnixUs(d time.Duration) uint64 {
	return uint64(time.Now().Add(d).UnixMicro())
}

// Single node: the page says a node sees its own published islands
// immediately and that an isolated node matches only self-hosted islands.
// Publish -> match (with the numeric and tag filters doing real work) ->
// claim -> release, and release again from a non-holder reports "lost".
func TestGang_SelfHostedPublishMatchClaimRelease(t *testing.T) {
	node := newMeshForCaps(t)
	defer node.Shutdown()

	criteria := docGangCriteria()

	// Nothing published yet: no match, and ClaimIsland reports found=false
	// without an error ("nothing matched").
	if got, err := node.MatchIslands(criteria); err != nil || len(got) != 0 {
		t.Fatalf("MatchIslands before publish = %v, %v; want empty, nil", got, err)
	}
	if island, found, err := node.ClaimIsland(criteria, untilUnixUs(time.Minute)); err != nil || found {
		t.Fatalf("ClaimIsland before publish = %#x, %v, %v; want found=false, nil", island, found, err)
	}

	// The host announces its tag through ordinary capability announcement.
	if err := node.AnnounceCapabilities(CapabilitySet{Tags: []string{"gpu:h100"}}); err != nil {
		t.Fatalf("AnnounceCapabilities: %v", err)
	}
	peers, err := node.PublishIslandTopology(docIslandRecord(0.1))
	if err != nil {
		t.Fatalf("PublishIslandTopology: %v", err)
	}
	if peers != 0 {
		t.Fatalf("PublishIslandTopology on an isolated node fanned out to %d peers, want 0", peers)
	}

	candidates, err := node.MatchIslands(criteria)
	if err != nil {
		t.Fatalf("MatchIslands: %v", err)
	}
	if !slices.Equal(candidates, []uint64{0xD0}) {
		t.Fatalf("MatchIslands = %#x, want [0xd0]", candidates)
	}

	// The filters are live: each one excludes the island on its own.
	tooBig := docGangCriteria()
	tooBig.MinUnits = 16
	wrongHost := docGangCriteria()
	wrongHost.TagsAll = []string{"gpu:a100"}
	needsOtherModel := docGangCriteria()
	needsOtherModel.RequireAll = []string{"model:b2"}
	tightLatency := docGangCriteria()
	p50 := uint32(500)
	tightLatency.MaxP50LatencyUs = &p50
	warm := docGangCriteria()
	warm.RequireAll = []string{"model:a1"}
	for name, c := range map[string]GangCriteria{
		"MinUnits 16":         tooBig,
		"host tag gpu:a100":   wrongHost,
		"RequireAll model:b2": needsOtherModel,
		"MaxP50LatencyUs 500": tightLatency,
	} {
		if got, err := node.MatchIslands(c); err != nil || len(got) != 0 {
			t.Fatalf("MatchIslands(%s) = %#x, %v; want empty", name, got, err)
		}
	}
	if got, err := node.MatchIslands(warm); err != nil || !slices.Equal(got, []uint64{0xD0}) {
		t.Fatalf("MatchIslands(RequireAll model:a1) = %#x, %v; want [0xd0]", got, err)
	}

	// Load is re-published on each heartbeat; a load over MaxLoad drops it.
	if _, err := node.PublishIslandTopology(docIslandRecord(0.9)); err != nil {
		t.Fatalf("re-publish at load 0.9: %v", err)
	}
	if got, err := node.MatchIslands(criteria); err != nil || len(got) != 0 {
		t.Fatalf("MatchIslands with island at load 0.9 > MaxLoad 0.7 = %#x, %v; want empty", got, err)
	}
	if _, err := node.PublishIslandTopology(docIslandRecord(0.1)); err != nil {
		t.Fatalf("re-publish at load 0.1: %v", err)
	}

	island, found, err := node.ClaimIsland(criteria, untilUnixUs(time.Minute))
	if err != nil {
		t.Fatalf("ClaimIsland: %v", err)
	}
	if !found || island != 0xD0 {
		t.Fatalf("ClaimIsland = %#x, found=%v; want 0xd0, true", island, found)
	}

	outcome, err := node.ReleaseIsland(island) // "won" or "lost"
	if err != nil {
		t.Fatalf("ReleaseIsland: %v", err)
	}
	if outcome != "won" {
		t.Fatalf("ReleaseIsland by the holder = %q, want \"won\"", outcome)
	}
	// No longer the holder: a second release is the stale-view "lost".
	if outcome, err := node.ReleaseIsland(island); err != nil || outcome != "lost" {
		t.Fatalf("second ReleaseIsland = %q, %v; want \"lost\", nil", outcome, err)
	}
	// Released islands are claimable again.
	if again, found, err := node.ClaimIsland(criteria, untilUnixUs(time.Minute)); err != nil || !found || again != 0xD0 {
		t.Fatalf("ClaimIsland after release = %#x, %v, %v; want 0xd0, true, nil", again, found, err)
	}
}

// Two nodes: the host publishes, the record fans out to its peer, the peer
// matches the remote island, and once one node holds it the other cannot
// claim it (found=false) nor release it ("lost") until the holder releases.
func TestGang_ClaimedIslandIsNotClaimableByAPeer(t *testing.T) {
	host, peer, cleanup := meshHandshakePair(t)
	defer cleanup()
	criteria := docGangCriteria()
	unbounded := docGangCriteria()
	unbounded.MaxLoad = nil // matches regardless of load — used after the claim

	if err := host.AnnounceCapabilities(CapabilitySet{Tags: []string{"gpu:h100"}}); err != nil {
		t.Fatalf("AnnounceCapabilities: %v", err)
	}
	fanout, err := host.PublishIslandTopology(docIslandRecord(0.1))
	if err != nil {
		t.Fatalf("PublishIslandTopology: %v", err)
	}
	if fanout != 1 {
		t.Fatalf("PublishIslandTopology fan-out = %d, want 1 (the one connected peer)", fanout)
	}

	// The peer matches only once the host's capability announcement and
	// island record have both converged into its folds.
	pollUntil(t, 30*time.Second, "peer matches the host's island",
		func() {
			_ = host.AnnounceCapabilities(CapabilitySet{Tags: []string{"gpu:h100"}})
			_, _ = host.PublishIslandTopology(docIslandRecord(0.1))
		},
		func() (bool, string) {
			got, err := peer.MatchIslands(criteria)
			if err != nil {
				return false, err.Error()
			}
			return slices.Equal(got, []uint64{0xD0}), "match=" + formatHexIDs(got)
		})

	// The host claims its own island.
	island, found, err := host.ClaimIsland(criteria, untilUnixUs(time.Minute))
	if err != nil || !found || island != 0xD0 {
		t.Fatalf("host ClaimIsland = %#x, %v, %v; want 0xd0, true, nil", island, found, err)
	}

	// The reservation broadcast and a later topology re-publish ride the same
	// session; the peer seeing the re-publish (load 0.95, which drops it out
	// of the MaxLoad-bounded match) is the observable that the reservation
	// sent before it has been delivered. There is no Go read of the
	// reservation fold to poll directly.
	if _, err := host.PublishIslandTopology(docIslandRecord(0.95)); err != nil {
		t.Fatalf("re-publish at 0.95: %v", err)
	}
	pollUntil(t, 30*time.Second, "peer sees the post-claim re-publish", nil,
		func() (bool, string) {
			bounded, err := peer.MatchIslands(criteria)
			if err != nil {
				return false, err.Error()
			}
			all, err := peer.MatchIslands(unbounded)
			if err != nil {
				return false, err.Error()
			}
			return len(bounded) == 0 && slices.Equal(all, []uint64{0xD0}),
				"bounded=" + formatHexIDs(bounded) + " unbounded=" + formatHexIDs(all)
		})

	// Contended: the peer's claim finds nothing it can take, and it is not
	// the holder, so its release is "lost".
	if got, found, err := peer.ClaimIsland(unbounded, untilUnixUs(time.Minute)); err != nil || found {
		t.Fatalf("peer ClaimIsland of a held island = %#x, found=%v, %v; want found=false, nil", got, found, err)
	}
	if outcome, err := peer.ReleaseIsland(0xD0); err != nil || outcome != "lost" {
		t.Fatalf("peer ReleaseIsland of a held island = %q, %v; want \"lost\"", outcome, err)
	}
	// The holder still holds it.
	if outcome, err := host.ReleaseIsland(0xD0); err != nil || outcome != "won" {
		t.Fatalf("host ReleaseIsland = %q, %v; want \"won\"", outcome, err)
	}

	// After the release (and a load back under the limit) the peer can claim.
	if _, err := host.PublishIslandTopology(docIslandRecord(0.1)); err != nil {
		t.Fatalf("re-publish at 0.1: %v", err)
	}
	pollUntil(t, 30*time.Second, "peer re-matches after the release", nil,
		func() (bool, string) {
			got, err := peer.MatchIslands(criteria)
			if err != nil {
				return false, err.Error()
			}
			return slices.Equal(got, []uint64{0xD0}), "match=" + formatHexIDs(got)
		})
	if got, found, err := peer.ClaimIsland(criteria, untilUnixUs(time.Minute)); err != nil || !found || got != 0xD0 {
		t.Fatalf("peer ClaimIsland after release = %#x, %v, %v; want 0xd0, true, nil", got, found, err)
	}
}

func formatHexIDs(ids []uint64) string { return fmt.Sprintf("%#x", ids) }
