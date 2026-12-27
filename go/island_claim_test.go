package net

// Exclusive island claims over real nodes: a host that decides alone, and two
// nodes that want its island. The host has just started, so it votes for
// nobody during the first 30 seconds: the test below waits for that once.

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func wantLost(t *testing.T, err error, reason string) {
	t.Helper()
	var lost *ClaimLostError
	if !errors.Is(err, ErrClaimLost) || !errors.As(err, &lost) || !strings.Contains(lost.Reason, reason) {
		t.Fatalf("got %v, want ErrClaimLost with %q", err, reason)
	}
	if lost.Island != 0xE6 {
		t.Fatalf("the error names island %#x", lost.Island)
	}
}

func TestIslandVotersJSON(t *testing.T) {
	voters := []uint64{1, 1<<64 - 1}
	encoded, err := json.Marshal(MeshConfig{IslandVoters: voters})
	if err != nil || !strings.Contains(string(encoded), `"island_voters":[1,18446744073709551615]`) {
		t.Fatalf("%s, %v", encoded, err)
	}
	if encoded, _ = json.Marshal(MeshConfig{}); strings.Contains(string(encoded), "island_voters") {
		t.Fatalf("%s sends unset voters", encoded)
	}
}

func TestExclusiveIslandClaims(t *testing.T) {
	if testing.Short() {
		t.Skip("waits 30 s for the host to vote")
	}
	addrs := make([]string, 3)
	addrs[0], addrs[1] = allocPortPair(t)
	addrs[2], _ = allocPortPair(t)
	nodes := make([]*MeshNode, 3)
	for i, addr := range addrs {
		node, err := NewMeshNode(MeshConfig{BindAddr: addr, PskHex: meshPsk})
		if err != nil {
			t.Fatal(err)
		}
		defer node.Shutdown()
		nodes[i] = node
	}
	host, a, b := nodes[0], nodes[1], nodes[2]
	key, err := host.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range []*MeshNode{a, b} {
		accepted := make(chan error, 1)
		go func() {
			_, err := host.Accept(node.NodeID())
			accepted <- err
		}()
		if err := node.Connect(addrs[0], key, host.NodeID()); err != nil {
			t.Fatal(err)
		}
		if err := <-accepted; err != nil {
			t.Fatal(err)
		}
	}
	for _, node := range nodes {
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	criteria := GangCriteria{TagsAll: []string{"gpu:h100"}}
	publish := func() {
		_ = host.AnnounceCapabilities(CapabilitySet{Tags: []string{"gpu:h100"}})
		_, _ = host.PublishIslandTopology(IslandRecord{ID: 0xE6, Units: []uint32{0}})
	}
	for _, node := range []*MeshNode{a, b} {
		_ = node.AnnounceCapabilities(CapabilitySet{})
		pollUntil(t, 15*time.Second, "both see the island", publish, func() (bool, string) {
			ids, err := node.MatchIslands(criteria)
			return err == nil && len(ids) == 1, formatHexIDs(ids)
		})
	}
	claim := func(node *MeshNode, limit time.Duration) *ExclusiveIsland {
		t.Helper()
		var claim *ExclusiveIsland
		pollUntil(t, limit, "a claim", publish, func() (bool, string) {
			var found bool
			var err error
			claim, found, err = node.ClaimIslandExclusive(ctx, criteria)
			if err != nil {
				return false, err.Error()
			}
			return found, "taken"
		})
		return claim
	}
	taken := func(node *MeshNode) {
		t.Helper()
		if claim, found, err := node.ClaimIslandExclusive(ctx, criteria); claim != nil || found || err != nil {
			t.Fatalf("the island is taken: got %v, %v, %v", claim, found, err)
		}
	}

	if _, _, err := a.ClaimIslandExclusive(ctx, criteria); !errors.Is(err, ErrTooFewVoters) {
		t.Fatalf("the host has just started: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := a.ClaimIslandExclusive(cancelled, criteria); !errors.Is(err, context.Canceled) {
		t.Fatalf("a context that has ended: %v", err)
	}

	// Two at once: one wins, every time.
	held := claim(a, 45*time.Second)
	if held.Island() != 0xE6 || held.FencingToken() == 0 {
		t.Fatalf("%#x, %d", held.Island(), held.FencingToken())
	}
	taken(b)
	taken(a)
	token := held.FencingToken()
	if err := held.Release(); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		var winner *ExclusiveIsland
		pollUntil(t, 10*time.Second, "one of the two", publish, func() (bool, string) {
			var wg sync.WaitGroup
			claims := make([]*ExclusiveIsland, 2)
			for i, node := range []*MeshNode{a, b} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					claims[i], _, _ = node.ClaimIslandExclusive(ctx, criteria)
				}()
			}
			wg.Wait()
			if claims[0] != nil && claims[1] != nil {
				t.Fatal("two holders")
			}
			winner = claims[0]
			if winner == nil {
				winner = claims[1]
			}
			return winner != nil, "neither"
		})
		if winner.FencingToken() <= token {
			t.Fatalf("token %d after %d", winner.FencingToken(), token)
		}
		token = winner.FencingToken()
		if err := winner.Release(); err != nil {
			t.Fatal(err)
		}
	}

	// A release ends Context, and can be repeated.
	held = claim(a, 10*time.Second)
	if held.Check() != nil || held.Context().Err() != nil {
		t.Fatal("held")
	}
	for range 2 {
		if err := held.Release(); err != nil {
			t.Fatal(err)
		}
	}
	<-held.Context().Done()
	wantLost(t, context.Cause(held.Context()), "released")
	wantLost(t, held.Check(), "released")

	// Forgotten: collected, reported and released.
	var out lockedBuffer
	log.SetOutput(&out)
	defer log.SetOutput(os.Stderr)
	func() { claim(b, 10*time.Second) }()
	pollUntil(t, 10*time.Second, "the collector", runtime.GC, func() (bool, string) {
		return strings.Contains(out.String(), "without Release"), out.String()
	})
	held = claim(a, 10*time.Second)

	// Lost: its node is gone, and the claim outlives it.
	started := time.Now()
	a.Shutdown()
	select {
	case <-held.Context().Done():
	case <-time.After(25 * time.Second):
		t.Fatal("the loss is not told")
	}
	if waited := time.Since(started); waited > 22*time.Second {
		t.Fatalf("told after %v", waited)
	}
	wantLost(t, context.Cause(held.Context()), "shut down")
	wantLost(t, held.Check(), "shut down")
	wantLost(t, held.Release(), "shut down")
	wantLost(t, held.Release(), "shut down")
	if _, _, err := a.ClaimIslandExclusive(ctx, criteria); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("a claim on a node that was shut down: %v", err)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
