package net

/*
#include "net.h"
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"runtime"
	"sync"
	"time"
	"unsafe"
)

var (
	// ErrClaimLost: an exclusive claim of an island was lost
	// (NET_ERR_ISLAND_CLAIM_LOST). The error is a *ClaimLostError. Work on
	// the island has to stop: another node may get it 10 seconds later.
	ErrClaimLost = errors.New("exclusive island claim lost")

	// ErrTooFewVoters: too few of an island's voters answered to say whether
	// it is taken (NET_ERR_ISLAND_TOO_FEW_VOTERS). A voter that has just
	// started answers nobody for 30 seconds.
	ErrTooFewVoters = errors.New("too few voters of the island answered")
)

// ClaimLostError says why an exclusive claim ended. errors.Is matches it with
// ErrClaimLost.
type ClaimLostError struct {
	Island uint64
	Reason string
}

func (e *ClaimLostError) Error() string {
	return fmt.Sprintf("%v: island %#x: %s", ErrClaimLost, e.Island, e.Reason)
}

// Is matches ErrClaimLost.
func (e *ClaimLostError) Is(target error) bool { return target == ErrClaimLost }

// By net_island_claim_check's out_reason.
var claimLostReasons = map[C.int]string{
	1: "no majority of its voters answered in time",
	2: "a majority of its voters refused to renew it",
	3: "the node was shut down",
	4: "it was released",
}

// How often a held claim is asked whether it was lost. Asking does not block,
// so a held claim occupies no operating system thread.
const claimCheckInterval = 100 * time.Millisecond

// ExclusiveIsland is an island that this node holds and no other node does,
// until it is released or lost. MeshNode.ClaimIslandExclusive returns one. All
// methods may be called from any goroutine.
//
// The claim renews itself. Do the work under Context, which is cancelled when
// the claim is lost: at the latest 20 seconds after the node was cut off, and
// at least 10 seconds before another node can have the island. Go cannot stop
// a goroutine that ignores its context; let such work ask Check between its
// steps. Release returns an error if the claim had been lost, so a caller that
// did neither learns it there.
//
// What the claim cannot do is take back what this node has already sent. A
// process that was paused may have a request on its way that arrives after the
// next holder has started. Hand FencingToken to the resource with every
// request, and let it refuse a token lower than the highest it has seen.
//
// Release a claim when the work is done. The island of a claim that is
// garbage collected without that is released too, with a line in the log: do
// not rely on it, as it can take arbitrarily long.
type ExclusiveIsland struct {
	state *claimState
}

// claimState is what the watching goroutine holds. It does not hold the
// ExclusiveIsland, so a forgotten one can be collected.
type claimState struct {
	island, token uint64
	ctx           context.Context
	cancel        context.CancelCauseFunc

	mu     sync.Mutex
	handle *C.net_island_claim_t // nil once released
	result error                 // of the release
}

// ClaimIslandExclusive matches islands and holds the first one that no other
// node holds, for work that must not run twice. It returns false when nothing
// matched or all of it is taken: try again later.
//
// The island's host decides who holds it, or the nodes named in
// MeshConfig.IslandVoters. If too few of them answer, the error is
// ErrTooFewVoters. Waiting for the votes takes up to 2 seconds for each island
// tried, on an operating system thread. If ctx ends meanwhile, its error is
// returned and an island that is won after that is released.
//
// The claim's Context is derived from ctx. Release the claim before
// MeshNode.Shutdown, or the island stays taken for 30 seconds, as it does
// after a crash. ReserveIsland on other nodes does not see an exclusive claim:
// use one or the other for an island.
func (m *MeshNode) ClaimIslandExclusive(ctx context.Context, crit GangCriteria) (*ExclusiveIsland, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	data, err := json.Marshal(crit)
	if err != nil {
		return nil, false, fmt.Errorf("marshal criteria: %w", err)
	}
	// The handle's memory is never given back, and a call on a node that was
	// freed is refused. So the lock need not be held for the votes, which
	// would keep Shutdown waiting.
	m.mu.RLock()
	node := m.handle
	m.mu.RUnlock()
	if node == nil {
		return nil, false, ErrShuttingDown
	}
	if err := waitingCalls.enter(); err != nil {
		return nil, false, err
	}
	type answer struct {
		handle *C.net_island_claim_t
		code   C.int
	}
	answered := make(chan answer, 1)
	go func() {
		defer waitingCalls.leave()
		cJSON := C.CString(string(data))
		defer C.free(unsafe.Pointer(cJSON))
		var found C.int
		var a answer
		a.code = C.net_mesh_claim_island_exclusive(node, cJSON, &found, &a.handle)
		answered <- a
	}()
	select {
	case a := <-answered:
		if err := islandClaimError(a.code); err != nil {
			return nil, false, err
		}
		if a.handle == nil {
			return nil, false, nil
		}
		return newExclusiveIsland(ctx, a.handle), true, nil
	case <-ctx.Done():
		go func() {
			if a := <-answered; a.handle != nil {
				C.net_island_claim_free(a.handle)
			}
		}()
		return nil, false, ctx.Err()
	}
}

func islandClaimError(code C.int) error {
	switch code {
	case C.NET_ERR_ISLAND_TOO_FEW_VOTERS:
		return ErrTooFewVoters
	case C.NET_ERR_SHUTTING_DOWN:
		return ErrShuttingDown
	default:
		return meshErrorFromCode(code)
	}
}

func newExclusiveIsland(ctx context.Context, handle *C.net_island_claim_t) *ExclusiveIsland {
	s := &claimState{
		island: uint64(C.net_island_claim_island(handle)),
		token:  uint64(C.net_island_claim_fencing_token(handle)),
		handle: handle,
	}
	s.ctx, s.cancel = context.WithCancelCause(ctx)
	go s.watch()
	claim := &ExclusiveIsland{s}
	runtime.SetFinalizer(claim, func(c *ExclusiveIsland) { c.state.forgotten() })
	return claim
}

func (s *claimState) watch() {
	ticker := time.NewTicker(claimCheckInterval)
	defer ticker.Stop()
	for range ticker.C {
		if err := s.check(); err != nil {
			s.cancel(err)
			return
		}
	}
}

func (s *claimState) forgotten() {
	log.Printf("net: an exclusive claim of island %#x was garbage collected without Release", s.island)
	go s.release()
}

// Island is the id of the island held.
func (c *ExclusiveIsland) Island() uint64 { return c.state.island }

// FencingToken is a number that is higher for every later holder of the
// island, on whatever node, and stays the same for this claim. A voter that
// restarts forgets the numbers it has seen; then the wall clocks of the
// claimants order them, which have to agree within 20 seconds.
func (c *ExclusiveIsland) FencingToken() uint64 { return c.state.token }

// Context is cancelled when the claim is lost or released, or the context
// given to ClaimIslandExclusive ends. context.Cause tells which: an
// ErrClaimLost for the claim.
func (c *ExclusiveIsland) Context() context.Context { return c.state.ctx }

// Check returns nil while the island is held, and an ErrClaimLost after that.
// It asks the clock at once and does not wait, so unlike Context it is right
// also just after the process was paused.
func (c *ExclusiveIsland) Check() error { return c.state.check() }

func (s *claimState) check() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkLocked()
}

func (s *claimState) checkLocked() error {
	reason := C.int(4)
	if s.handle != nil {
		switch code := C.net_island_claim_check(s.handle, &reason); code {
		case 0:
			return nil
		case C.NET_ERR_ISLAND_CLAIM_LOST:
		default:
			return islandClaimError(code)
		}
	}
	return &ClaimLostError{Island: s.island, Reason: claimLostReasons[reason]}
}

// Release gives the island back, so that another node can have it at once,
// and cancels Context. It returns an ErrClaimLost if the claim had been lost
// before: the work may then have overlapped with another node's. Later calls
// return what the first one did, so it can be deferred as well.
func (c *ExclusiveIsland) Release() error { return c.state.release() }

func (s *claimState) release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handle == nil {
		return s.result
	}
	s.result = s.checkLocked()
	if C.net_island_claim_release(s.handle) != 0 && s.result == nil {
		// Lost between the two.
		s.result = s.checkLocked()
	}
	C.net_island_claim_free(s.handle)
	s.handle = nil
	if s.result != nil {
		s.cancel(s.result)
	} else {
		s.cancel(s.checkLocked())
	}
	return s.result
}
