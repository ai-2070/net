package net

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The reducers are covered by the Rust unit tests in
// src/adapter/net/cortex/view/. These tests hold what the binding adds:
// JSON across the C boundary, key shapes, the watch channel, snapshot
// round-trip and error mapping.

const ordersView = `{
	"key": ["/tenant", "/order"],
	"fields": {
		"status":  { "op": "last", "path": "/status" },
		"events":  { "op": "count" },
		"total":   { "op": "sum", "path": "/amount" },
		"history": { "op": "append", "path": "/status", "cap": 2 }
	},
	"delete_when": { "path": "/status", "equals": "deleted" }
}`

type orderRow struct {
	Status  string   `json:"status"`
	Events  int      `json:"events"`
	Total   int64    `json:"total"`
	History []string `json:"history"`
}

var viewChannelSeq atomic.Uint64

func viewChannel() string {
	return fmt.Sprintf("go/test/view-%d", viewChannelSeq.Add(1))
}

func openTestView(t *testing.T, r *Redex, channel string, config any) *ViewAdapter {
	t.Helper()
	v, err := OpenView(r, channel, testOrigin, config, false)
	if err != nil {
		t.Fatalf("OpenView: %v", err)
	}
	t.Cleanup(func() { _ = v.Close() })
	return v
}

func viewIngest(t *testing.T, v *ViewAdapter, event any) uint64 {
	t.Helper()
	seq, err := v.Ingest(event)
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	return seq
}

func viewSettle(t *testing.T, v *ViewAdapter, seq uint64) {
	t.Helper()
	if err := v.WaitForToken(v.Token(seq), 5*time.Second); err != nil {
		t.Fatalf("WaitForToken(%d): %v", seq, err)
	}
}

type order struct {
	Tenant string `json:"tenant,omitempty"`
	Order  int    `json:"order"`
	Status string `json:"status,omitempty"`
	Amount any    `json:"amount,omitempty"`
}

func TestViewFoldsEventsIntoRows(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	v := openTestView(t, r, viewChannel(), ordersView)

	viewIngest(t, v, order{"a", 1, "placed", 40})
	viewIngest(t, v, order{"a", 2, "placed", 5})
	viewIngest(t, v, order{"b", 1, "placed", 7})
	viewSettle(t, v, viewIngest(t, v, order{"a", 1, "paid", 2}))

	if n, err := v.Count(); err != nil || n != 3 {
		t.Fatalf("Count = %d, %v; want 3", n, err)
	}
	// The integer key component 1 is the row key "1".
	var row orderRow
	ok, err := v.GetInto(&row, "a", "1")
	if err != nil || !ok {
		t.Fatalf("GetInto = %v, %v", ok, err)
	}
	if row.Status != "paid" || row.Events != 2 || row.Total != 42 ||
		strings.Join(row.History, ",") != "placed,paid" {
		t.Fatalf("row = %+v", row)
	}
	if _, ok, err := v.Get("a", "9"); err != nil || ok {
		t.Fatalf("Get of a missing row = ok %v, err %v", ok, err)
	}

	keys := func(rows []ViewRow) string {
		var out []string
		for _, r := range rows {
			out = append(out, strings.Join(r.Key, "/"))
		}
		return strings.Join(out, " ")
	}
	rows, err := v.List(&ViewListOptions{Prefix: []string{"a"}})
	if err != nil || keys(rows) != "a/1 a/2" {
		t.Fatalf("List(prefix a) = %q, %v", keys(rows), err)
	}
	first, err := v.List(&ViewListOptions{Limit: 1})
	if err != nil || len(first) != 1 {
		t.Fatalf("List(limit 1) = %d rows, %v", len(first), err)
	}
	rest, err := v.List(&ViewListOptions{After: first[0].Key})
	if err != nil || keys(rest) != "a/2 b/1" {
		t.Fatalf("List(after) = %q, %v", keys(rest), err)
	}
	all, err := v.List(nil)
	if err != nil || len(all) != 3 {
		t.Fatalf("List(nil) = %d rows, %v", len(all), err)
	}
}

func TestViewSkipsAndCountsBadEvents(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	v := openTestView(t, r, viewChannel(), ordersView)

	viewIngest(t, v, order{"a", 1, "placed", 1})
	viewIngest(t, v, order{"", 1, "", 1}) // no tenant: key error
	seq := viewIngest(t, v, order{"a", 1, "paid", "lots"})
	viewSettle(t, v, seq)

	// The bad amount skipped only `total`; the same event still updated
	// the other fields.
	var row orderRow
	if ok, err := v.GetInto(&row, "a", "1"); err != nil || !ok {
		t.Fatalf("GetInto = %v, %v", ok, err)
	}
	if row.Status != "paid" || row.Events != 2 || row.Total != 1 {
		t.Fatalf("row = %+v", row)
	}
	stats, err := v.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.Applied != 2 || stats.KeyErrors != 1 || stats.TypeErrors != 1 ||
		stats.PayloadErrors != 0 || stats.LastErrorSeq == nil || *stats.LastErrorSeq != seq {
		t.Fatalf("stats = %+v", stats)
	}
	if !v.IsRunning() {
		t.Fatal("a skipped event must not stop the view")
	}
}

func TestViewKeyShapesAndConfigForms(t *testing.T) {
	r := NewRedex("")
	defer r.Free()

	// A config given as a Go value, and a single-component key.
	byID := openTestView(t, r, viewChannel(), map[string]any{
		"key":    "/id",
		"fields": map[string]any{"n": map[string]any{"op": "count"}},
	})
	viewSettle(t, byID, viewIngest(t, byID, map[string]string{"id": "x"}))
	if row, ok, err := byID.Get("x"); err != nil || !ok || string(row) != `{"n":1}` {
		t.Fatalf("Get(x) = %s, %v, %v", row, ok, err)
	}

	// A view without a key has one row, read with no arguments.
	single := openTestView(t, r, viewChannel(), []byte(`{"fields":{"n":{"op":"count"}}}`))
	seq, err := single.IngestJSON(`[1, "two", null]`)
	if err != nil {
		t.Fatal(err)
	}
	viewSettle(t, single, seq)
	if row, ok, err := single.Get(); err != nil || !ok || string(row) != `{"n":1}` {
		t.Fatalf("Get() = %s, %v, %v", row, ok, err)
	}

	canonical, err := single.ConfigJSON()
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"envelope":"cortex","fields":{"n":{"op":"count"}},"on_error":"skip"}`
	if canonical != want {
		t.Fatalf("ConfigJSON = %s\nwant %s", canonical, want)
	}
	// The canonical form is itself a valid config.
	again := openTestView(t, r, viewChannel(), canonical)
	if got, err := again.ConfigJSON(); err != nil || got != canonical {
		t.Fatalf("reopened ConfigJSON = %s, %v", got, err)
	}
}

func TestViewRejectsABadConfigAndSaysWhy(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	for config, wantText := range map[string]string{
		`{"fields":{"n":{"op":"average","path":"/x"}}}`: "unknown op",
		`{"fields":{"n":{"op":"count"}},"extra":1}`:     "unknown key",
		// The terse form from an earlier draft of the design.
		`{"fields":{"status":{"last":"/status"}}}`: `"op"`,
		`{not json`: "not valid JSON",
	} {
		_, err := OpenView(r, viewChannel(), testOrigin, config, false)
		if !errors.Is(err, ErrInvalidJSON) {
			t.Errorf("%s: err = %v, want ErrInvalidJSON", config, err)
			continue
		}
		if !strings.Contains(err.Error(), wantText) {
			t.Errorf("%s: err = %q, want it to mention %q", config, err, wantText)
		}
	}

	v := openTestView(t, r, viewChannel(), `{"fields":{"n":{"op":"count"}}}`)
	if _, err := v.IngestJSON("{not json"); !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("IngestJSON of non-JSON: err = %v, want ErrInvalidJSON", err)
	}
}

func TestViewWatchYieldsCurrentRowChangesAndDelete(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	v := openTestView(t, r, viewChannel(), ordersView)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rows, errs, err := v.Watch(ctx, "a", "1")
	if err != nil {
		t.Fatal(err)
	}
	next := func() json.RawMessage {
		t.Helper()
		select {
		case row, ok := <-rows:
			if !ok {
				t.Fatal("watch channel closed early")
			}
			return row
		case err := <-errs:
			t.Fatalf("watch error: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("no watch value within 5s")
		}
		return nil
	}

	if row := next(); row != nil {
		t.Fatalf("first value = %s, want nil for an absent row", row)
	}
	viewSettle(t, v, viewIngest(t, v, order{"a", 1, "placed", 4}))
	var row orderRow
	if err := json.Unmarshal(next(), &row); err != nil || row.Status != "placed" || row.Total != 4 {
		t.Fatalf("after ingest: row = %+v, err %v", row, err)
	}
	viewSettle(t, v, viewIngest(t, v, order{"a", 1, "deleted", nil}))
	if row := next(); row != nil {
		t.Fatalf("after delete: value = %s, want nil", row)
	}

	cancel()
	select {
	case _, ok := <-rows:
		if ok {
			// One value may already have been queued; the next read closes.
			if _, ok := <-rows; ok {
				t.Fatal("watch channel still open after cancel")
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch channel not closed after cancel")
	}
}

func TestViewWatchEndsWhenTheViewCloses(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	v, err := OpenView(r, viewChannel(), testOrigin, ordersView, false)
	if err != nil {
		t.Fatal(err)
	}
	rows, errs, err := v.Watch(context.Background(), "a", "1")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case row, ok := <-rows:
		if !ok {
			t.Fatal("watch channel closed before the view did")
		}
		if row != nil {
			t.Fatalf("first value = %s, want nil", row)
		}
	case err := <-errs:
		t.Fatalf("watch error before close: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no first watch value")
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	// No context cancel: closing the view alone must close the channel,
	// as a clean end (no error).
	select {
	case _, ok := <-rows:
		if ok {
			t.Fatal("a value arrived after close; want the channel closed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the watch channel did not close after the view closed")
	}
	if err, ok := <-errs; ok && err != nil {
		t.Fatalf("watch ended with an error: %v", err)
	}
}

func TestViewSnapshotRestoreDoesNotDoubleCount(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	channel := viewChannel()
	v := openTestView(t, r, channel, ordersView)

	viewIngest(t, v, order{"a", 1, "placed", 10})
	viewIngest(t, v, order{"a", 1, "", "bad"}) // skipped field, early in the log
	seq := viewIngest(t, v, order{"a", 1, "paid", 5})
	viewSettle(t, v, seq)
	state, lastSeq, hasLastSeq, err := v.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !hasLastSeq || lastSeq != seq {
		t.Fatalf("snapshot position = %d (has %v), want %d", lastSeq, hasLastSeq, seq)
	}
	// One more event after the snapshot, for the restore to replay.
	viewSettle(t, v, viewIngest(t, v, order{"a", 1, "shipped", 1}))
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}

	restored, err := OpenViewFromSnapshot(r, channel, testOrigin, ordersView, false, state, lastSeq, hasLastSeq)
	if err != nil {
		t.Fatalf("OpenViewFromSnapshot: %v", err)
	}
	defer restored.Close()
	var row orderRow
	if ok, err := restored.GetInto(&row, "a", "1"); err != nil || !ok {
		t.Fatalf("GetInto = %v, %v", ok, err)
	}
	if row.Status != "shipped" || row.Events != 4 || row.Total != 16 {
		t.Fatalf("restored row = %+v, want shipped / 4 events / total 16", row)
	}
	if stats, err := restored.Stats(); err != nil || stats.TypeErrors != 1 {
		t.Fatalf("restored stats = %+v, %v", stats, err)
	}

	// The same snapshot under a different config is refused, with a reason.
	other := `{"key":["/tenant","/order"],"fields":{"events":{"op":"count"}}}`
	_, err = OpenViewFromSnapshot(r, channel, testOrigin, other, false, state, lastSeq, hasLastSeq)
	if !errors.Is(err, ErrCortexFold) || !strings.Contains(err.Error(), "different view config") {
		t.Fatalf("restore under another config: err = %v", err)
	}
}

func TestViewRawEnvelopeFoldsAPlainRedexLog(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	channel := viewChannel()
	f, err := r.OpenFile(channel, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, n := range []int{2, 3} {
		if _, err := f.Append([]byte(fmt.Sprintf(`{"id":"a","n":%d}`, n))); err != nil {
			t.Fatal(err)
		}
	}

	v := openTestView(t, r, channel,
		`{"envelope":"raw","key":"/id","fields":{"total":{"op":"sum","path":"/n"}}}`)
	// No wait: OpenView returns caught up.
	if row, ok, err := v.Get("a"); err != nil || !ok || string(row) != `{"total":5}` {
		t.Fatalf("Get(a) = %s, %v, %v", row, ok, err)
	}
}

func TestViewStopHaltsAndWaitersLearnOfIt(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	v := openTestView(t, r, viewChannel(),
		`{"on_error":"stop","key":"/id","fields":{"total":{"op":"sum","path":"/x"}}}`)

	viewSettle(t, v, viewIngest(t, v, map[string]any{"id": "a", "x": 1}))
	viewIngest(t, v, map[string]any{"id": "a", "x": "oops"})
	after := viewIngest(t, v, map[string]any{"id": "a", "x": 1})

	if err := v.WaitForSeq(after, 5*time.Second); !errors.Is(err, ErrFoldStopped) {
		t.Fatalf("WaitForSeq after a stop: err = %v, want ErrFoldStopped", err)
	}
	if v.IsRunning() {
		t.Fatal("the view should have stopped")
	}
	if row, ok, err := v.Get("a"); err != nil || !ok || string(row) != `{"total":1}` {
		t.Fatalf("Get(a) = %s, %v, %v", row, ok, err)
	}
	if err := v.WaitForToken(v.Token(after), time.Second); !errors.Is(err, ErrFoldStopped) {
		t.Fatalf("WaitForToken after a stop: err = %v, want ErrFoldStopped", err)
	}
}

func TestViewTokenFromAnotherOriginIsRefused(t *testing.T) {
	r := NewRedex("")
	defer r.Free()
	v := openTestView(t, r, viewChannel(), `{"fields":{"n":{"op":"count"}}}`)
	foreign := WriteToken{OriginHash: testOrigin + 1, ChannelHash: v.ChannelHash(), Seq: 0}
	if err := v.WaitForToken(foreign, 10*time.Millisecond); !errors.Is(err, ErrWrongOrigin) {
		t.Fatalf("err = %v, want ErrWrongOrigin", err)
	}
	// A zero timeout polls: nothing has been written, so it times out.
	if err := v.WaitForToken(v.Token(0), 0); !errors.Is(err, ErrTokenTimeout) {
		t.Fatalf("poll: err = %v, want ErrTokenTimeout", err)
	}
}
