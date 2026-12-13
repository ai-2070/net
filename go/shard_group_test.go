// Coverage for the task fan-out calls the docs page shows
// (web/src/content/docs/guides/task-lifecycle.md "Fan out and join"):
// NewShardGroup, WorkflowAdapter.FanOut and WorkflowAdapter.TryJoin, with
// all four join kinds the page's switch names.

package net

import (
	"slices"
	"testing"
)

// waitFold waits for the workflow fold to catch up to seq (transitions are
// appends; the page's `WaitForSeq`).
func waitFold(t *testing.T, wf *WorkflowAdapter, seq uint64) {
	t.Helper()
	if err := wf.WaitForSeq(seq, 5000); err != nil {
		t.Fatalf("WaitForSeq(%d): %v", seq, err)
	}
}

func taskStatus(t *testing.T, wf *WorkflowAdapter, id uint64) string {
	t.Helper()
	st, err := wf.Get(id)
	if err != nil {
		t.Fatalf("Get(%d): %v", id, err)
	}
	if st == nil {
		return ""
	}
	return st.Status
}

func completeTask(t *testing.T, wf *WorkflowAdapter, id uint64) uint64 {
	t.Helper()
	if _, err := wf.Start(id); err != nil {
		t.Fatalf("Start(%d): %v", id, err)
	}
	seq, err := wf.Complete(id)
	if err != nil {
		t.Fatalf("Complete(%d): %v", id, err)
	}
	return seq
}

// FanOut submits every shard; TryJoin is "pending" until every shard is
// done, then submits the reduce task exactly once ("submitted" at join.Seq,
// then "already_submitted").
func TestShardGroup_FanOutThenJoinSubmitsReduceOnce(t *testing.T) {
	r, wf := openWorkflow(t)
	defer r.Free()
	defer wf.Free()

	shardIDs := []uint64{101, 102, 103}
	reduceID := uint64(199)

	// Explicit shard ids, plus the reduce task id.
	group, err := NewShardGroup(shardIDs, reduceID)
	if err != nil {
		t.Fatalf("NewShardGroup: %v", err)
	}
	defer group.Free()
	seq, err := wf.FanOut(group)
	if err != nil {
		t.Fatalf("FanOut: %v", err)
	}
	waitFold(t, wf, seq)
	for _, id := range shardIDs {
		if got := taskStatus(t, wf, id); got != "submitted" {
			t.Fatalf("shard %d status after FanOut = %q, want submitted", id, got)
		}
	}
	if got := taskStatus(t, wf, reduceID); got != "" {
		t.Fatalf("reduce task exists before the join: status %q", got)
	}

	join, err := wf.TryJoin(group)
	if err != nil {
		t.Fatalf("TryJoin (no shard done): %v", err)
	}
	if join.Kind != "pending" {
		t.Fatalf("TryJoin with no shard done = %+v, want pending", join)
	}

	// Two of three done: still pending, and no reduce task yet.
	waitFold(t, wf, completeTask(t, wf, 101))
	waitFold(t, wf, completeTask(t, wf, 102))
	if join, err := wf.TryJoin(group); err != nil || join.Kind != "pending" {
		t.Fatalf("TryJoin with 2/3 done = %+v, %v; want pending", join, err)
	}
	if got := taskStatus(t, wf, reduceID); got != "" {
		t.Fatalf("reduce task submitted before every shard was done: status %q", got)
	}

	// Last shard done: the join submits the reduce task itself.
	waitFold(t, wf, completeTask(t, wf, 103))
	join, err = wf.TryJoin(group)
	if err != nil {
		t.Fatalf("TryJoin (all done): %v", err)
	}
	if join.Kind != "submitted" {
		t.Fatalf("TryJoin with all shards done = %+v, want submitted", join)
	}
	if join.Seq <= seq {
		t.Fatalf("join.Seq = %d, want an append after the fan-out (> %d)", join.Seq, seq)
	}
	waitFold(t, wf, join.Seq)
	if got := taskStatus(t, wf, reduceID); got != "submitted" {
		t.Fatalf("reduce task status after the join = %q, want submitted", got)
	}

	// Idempotent: a later join reports the earlier submission.
	again, err := wf.TryJoin(group)
	if err != nil {
		t.Fatalf("TryJoin (again): %v", err)
	}
	if again.Kind != "already_submitted" {
		t.Fatalf("second TryJoin = %+v, want already_submitted", again)
	}
	counts, err := wf.StatusCounts()
	if err != nil {
		t.Fatalf("StatusCounts: %v", err)
	}
	if counts.Done != 3 || counts.Submitted != 1 {
		t.Fatalf("counts = %+v, want Done=3 (shards) Submitted=1 (the one reduce)", counts)
	}
}

// AllOrNothing (the only Go policy): a failed shard surfaces as a "failed"
// join listing that shard, and the reduce task is not submitted.
func TestShardGroup_FailedShardFailsTheJoin(t *testing.T) {
	r, wf := openWorkflow(t)
	defer r.Free()
	defer wf.Free()

	group, err := NewShardGroup([]uint64{201, 202, 203}, 299)
	if err != nil {
		t.Fatalf("NewShardGroup: %v", err)
	}
	defer group.Free()
	seq, err := wf.FanOut(group)
	if err != nil {
		t.Fatalf("FanOut: %v", err)
	}
	waitFold(t, wf, seq)

	waitFold(t, wf, completeTask(t, wf, 201))
	if _, err := wf.Start(202); err != nil {
		t.Fatalf("Start(202): %v", err)
	}
	failSeq, err := wf.Fail(202)
	if err != nil {
		t.Fatalf("Fail(202): %v", err)
	}
	waitFold(t, wf, failSeq)

	join, err := wf.TryJoin(group)
	if err != nil {
		t.Fatalf("TryJoin: %v", err)
	}
	if join.Kind != "failed" {
		t.Fatalf("TryJoin with a failed shard = %+v, want failed", join)
	}
	if !slices.Equal(join.Failed, []uint64{202}) {
		t.Fatalf("join.Failed = %v, want [202]", join.Failed)
	}
	if got := taskStatus(t, wf, 299); got != "" {
		t.Fatalf("reduce task submitted despite a failed shard: status %q", got)
	}
}
