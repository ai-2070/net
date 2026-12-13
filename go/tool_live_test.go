// Live two-node coverage for the AI-tool surface the docs pages show
// (web/src/content/docs/guides/nrpc.md "Tools" and
// guides/discover-and-invoke.md "Watch"): ListTools, RegisterStreamingTool,
// CallToolStreaming and WatchTools (+ WatchOptions).
//
// The provider registers and announces exactly as the page does — Go
// announces only the `ai-tool:` discovery tags
// (`AnnounceCapabilities(CapabilitySet{Tags: wire.Tags})`) — and the caller
// reads its own fold / routes by name.

package net

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

type docWebSearchArgs struct {
	Query string `json:"query"`
}

type docWebSearchReply struct {
	Hits []string `json:"hits"`
}

type docSummarizeArgs struct {
	Text string `json:"text"`
}

// announceTools is the page's announce step: merge the descriptors into a
// CapabilitySetWire and announce its tags.
func announceTools(t *testing.T, node *MeshNode, descs ...ToolDescriptor) {
	t.Helper()
	wire := AddToolCapabilitiesToAnnounce(CapabilitySetWire{}, descs)
	// The Tools entries are what a peer's ListTools and WatchTools read;
	// the ai-tool: tags alone leave a tool callable and unlisted.
	tools := make([]ToolCaps, 0, len(descs))
	for _, d := range descs {
		tools = append(tools, ToolCaps{ToolID: d.ToolID, Name: d.Name, Version: d.Version, Stateless: true})
	}
	if err := node.AnnounceCapabilities(CapabilitySet{Tags: wire.Tags, Tools: tools}); err != nil {
		t.Fatalf("AnnounceCapabilities: %v", err)
	}
}

func findTool(tools []ToolDescriptor, toolID string) (ToolDescriptor, bool) {
	for _, tool := range tools {
		if tool.ToolID == toolID {
			return tool, true
		}
	}
	return ToolDescriptor{}, false
}

// nrpc.md "Discovering tools" + "Calling a tool": a peer's announced tool
// shows up in the caller's ListTools (read from its local fold), and
// CallTool routes to it by name.
func TestToolLive_ListToolsSeesAnnouncedPeerTool(t *testing.T) {
	a, b, rpcA, rpcB := typedRpcPair(t)

	tools, err := ListTools(rpcA)
	if err != nil {
		t.Fatalf("ListTools before announce: %v", err)
	}
	if _, ok := findTool(tools, "web_search"); ok {
		t.Fatalf("web_search listed before anyone served it: %+v", tools)
	}

	desc, err := DescriptorFor(ToolOptions{
		Name:        "web_search",
		Description: "Search the public web and return ranked results.",
		Tags:        []string{"web"},
	})
	if err != nil {
		t.Fatalf("DescriptorFor: %v", err)
	}
	handle, err := RegisterTool[docWebSearchArgs, docWebSearchReply](rpcB, desc,
		func(args docWebSearchArgs) (docWebSearchReply, error) {
			return docWebSearchReply{Hits: []string{"result for " + args.Query}}, nil
		},
	)
	if err != nil {
		t.Fatalf("RegisterTool: %v", err)
	}
	defer handle.Close()

	// Step 1 — the page's announce (`CapabilitySet{Tags: wire.Tags}`): the
	// `ai-tool:web_search` tag folds on the caller and CallTool routes by
	// name. (The core throttles a node's announce broadcasts to one per
	// 10 s, and the serve itself already broadcast once, so this wait is
	// ~10 s by construction.)
	pollUntil(t, 30*time.Second, "ai-tool:web_search folded on the caller",
		func() { announceTools(t, b, desc) },
		func() (bool, string) {
			nodes, err := rpcA.Raw().FindServiceNodes("web_search")
			if err != nil {
				return false, err.Error()
			}
			peers, err := a.FindNodes(CapabilityFilter{RequireTags: []string{"ai-tool:web_search"}})
			if err != nil {
				return false, err.Error()
			}
			return slices.Contains(nodes, b.NodeID()) && slices.Contains(peers, b.NodeID()),
				fmt.Sprintf("route=%#x tagged=%#x", nodes, peers)
		})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reply, err := CallTool[docWebSearchArgs, docWebSearchReply](
		ctx, rpcA, "web_search", docWebSearchArgs{Query: "net mesh"},
	)
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if !slices.Equal(reply.Hits, []string{"result for net mesh"}) {
		t.Fatalf("CallTool reply = %+v", reply)
	}

	// The listing comes from the announcement's Tools entries, never from
	// the ai-tool: tags (tag_codec::tools_from_tags), which is why the page
	// announces both.
	// The caller's fold then lists it.
	toolCaps := []ToolCaps{{ToolID: desc.ToolID, Name: desc.Name, Version: desc.Version, Stateless: true}}
	wire := AddToolCapabilitiesToAnnounce(CapabilitySetWire{}, []ToolDescriptor{desc})
	var listed ToolDescriptor
	pollUntil(t, 30*time.Second, "web_search in the caller's ListTools",
		func() { _ = b.AnnounceCapabilities(CapabilitySet{Tags: wire.Tags, Tools: toolCaps}) },
		func() (bool, string) {
			tools, err := ListTools(rpcA)
			if err != nil {
				return false, err.Error()
			}
			tool, ok := findTool(tools, "web_search")
			listed = tool
			return ok, "tools=" + toolIDs(tools)
		})
	if listed.NodeCount != 1 {
		t.Fatalf("listed web_search NodeCount = %d, want 1 (the provider)", listed.NodeCount)
	}
	if listed.Version != "1.0.0" || listed.Name != "web_search" {
		t.Fatalf("listed web_search = %+v, want Name web_search, Version 1.0.0", listed)
	}
	t.Logf("caller lists: %s (v%s) — %d nodes", listed.ToolID, listed.Version, listed.NodeCount)
}

func toolIDs(tools []ToolDescriptor) string {
	ids := make([]string, 0, len(tools))
	for _, tool := range tools {
		ids = append(ids, tool.ToolID)
	}
	b, _ := json.Marshal(ids)
	return string(b)
}

// recvAllToolEvents drains a ToolEventStream to ok=false.
func recvAllToolEvents(t *testing.T, stream *ToolEventStream) []ToolEvent {
	t.Helper()
	var events []ToolEvent
	for {
		event, ok, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv after %d events: %v", len(events), err)
		}
		if !ok {
			return events
		}
		events = append(events, event)
		if len(events) > 100 {
			t.Fatal("tool stream never ended")
		}
	}
}

// nrpc.md streaming tools: RegisterStreamingTool's handler writes Delta
// events then a Result through the sink; CallToolStreaming (routed by name)
// yields them in order, the Result is terminal, and the stream ends.
// The two wrapper contracts the page describes are pinned too: a handler
// error becomes a terminal `handler_error` event, and a stream that ends
// with no terminal gets one synthesized `missing_terminal` error.
func TestToolLive_StreamingToolRoundTrip(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	desc, err := DescriptorFor(ToolOptions{
		Name:        "summarize",
		Description: "Summarize text, streaming tokens as they generate.",
	})
	if err != nil {
		t.Fatalf("DescriptorFor: %v", err)
	}
	generateTokens := func(args docSummarizeArgs) []string {
		return []string{"sum", "mar", "y:" + args.Text}
	}
	handle, err := RegisterStreamingTool[docSummarizeArgs](rpcB, desc,
		func(args docSummarizeArgs, sink *TypedResponseSink[ToolEvent]) error {
			for _, token := range generateTokens(args) {
				data, _ := json.Marshal(map[string]string{"token": token})
				event := ToolEvent{Type: ToolEventDelta, Data: data}
				if err := sink.Send(event); err != nil {
					return err
				}
			}
			done := ToolEvent{Type: ToolEventResult, Data: []byte(`{}`)}
			return sink.Send(done)
		},
	)
	if err != nil {
		t.Fatalf("RegisterStreamingTool: %v", err)
	}
	defer handle.Close()
	if !handle.Descriptor.Streaming {
		t.Fatal("RegisterStreamingTool must stamp the descriptor Streaming=true")
	}

	failDesc, _ := DescriptorFor(ToolOptions{Name: "summarize.fail"})
	failHandle, err := RegisterStreamingTool[docSummarizeArgs](rpcB, failDesc,
		func(args docSummarizeArgs, sink *TypedResponseSink[ToolEvent]) error {
			if err := sink.Send(ToolEvent{Type: ToolEventDelta, Data: []byte(`{"token":"partial"}`)}); err != nil {
				return err
			}
			return errors.New("model unavailable")
		},
	)
	if err != nil {
		t.Fatalf("RegisterStreamingTool(fail): %v", err)
	}
	defer failHandle.Close()

	openDesc, _ := DescriptorFor(ToolOptions{Name: "summarize.noterminal"})
	openHandle, err := RegisterStreamingTool[docSummarizeArgs](rpcB, openDesc,
		func(args docSummarizeArgs, sink *TypedResponseSink[ToolEvent]) error {
			return sink.Send(ToolEvent{Type: ToolEventDelta, Data: []byte(`{"token":"only"}`)})
		},
	)
	if err != nil {
		t.Fatalf("RegisterStreamingTool(noterminal): %v", err)
	}
	defer openHandle.Close()

	announceTools(t, b, handle.Descriptor, failHandle.Descriptor, openHandle.Descriptor)
	for _, name := range []string{"summarize", "summarize.fail", "summarize.noterminal"} {
		waitForServiceRoute(t, rpcA, b, name)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Happy path, the page's caller loop.
	stream, err := CallToolStreaming[docSummarizeArgs](ctx, rpcA, "summarize", docSummarizeArgs{Text: "hi"})
	if err != nil {
		t.Fatalf("CallToolStreaming: %v", err)
	}
	events := recvAllToolEvents(t, stream)
	stream.Close()
	if len(events) != 4 {
		t.Fatalf("summarize events = %d (%+v), want 3 deltas + 1 result", len(events), events)
	}
	var tokens []string
	for i, event := range events[:3] {
		if event.Type != ToolEventDelta {
			t.Fatalf("event %d type = %q, want delta", i, event.Type)
		}
		var payload map[string]string
		if err := json.Unmarshal(event.Data, &payload); err != nil {
			t.Fatalf("event %d data %q: %v", i, event.Data, err)
		}
		tokens = append(tokens, payload["token"])
	}
	if !slices.Equal(tokens, []string{"sum", "mar", "y:hi"}) {
		t.Fatalf("delta tokens = %q, want [sum mar y:hi] in order", tokens)
	}
	if last := events[3]; last.Type != ToolEventResult || !last.IsTerminal() || string(last.Data) != `{}` {
		t.Fatalf("final event = %+v, want terminal result {}", last)
	}

	// Handler error -> terminal handler_error after the partial delta.
	failStream, err := CallToolStreaming[docSummarizeArgs](ctx, rpcA, "summarize.fail", docSummarizeArgs{Text: "x"})
	if err != nil {
		t.Fatalf("CallToolStreaming(fail): %v", err)
	}
	failEvents := recvAllToolEvents(t, failStream)
	failStream.Close()
	if len(failEvents) != 2 || failEvents[0].Type != ToolEventDelta {
		t.Fatalf("summarize.fail events = %+v, want [delta, error]", failEvents)
	}
	if e := failEvents[1]; e.Type != ToolEventError || e.Code != "handler_error" || e.ErrMsg != "model unavailable" {
		t.Fatalf("summarize.fail terminal = %+v, want error handler_error / %q", e, "model unavailable")
	}

	// No terminal from the handler -> one synthesized missing_terminal.
	openStream, err := CallToolStreaming[docSummarizeArgs](ctx, rpcA, "summarize.noterminal", docSummarizeArgs{Text: "x"})
	if err != nil {
		t.Fatalf("CallToolStreaming(noterminal): %v", err)
	}
	openEvents := recvAllToolEvents(t, openStream)
	openStream.Close()
	if len(openEvents) != 2 || openEvents[0].Type != ToolEventDelta {
		t.Fatalf("summarize.noterminal events = %+v, want [delta, synthesized error]", openEvents)
	}
	if e := openEvents[1]; e.Type != ToolEventError || e.Code != "missing_terminal" {
		t.Fatalf("summarize.noterminal terminal = %+v, want synthesized missing_terminal", e)
	}
}

// discover-and-invoke.md "Watch": WatchTools returns a baseline taken before
// the watch opens plus a change channel; a tool a peer announces afterwards
// arrives as an "added" change. Cancelling the ctx ends the watch (both
// channels close).
//
// Regression: net_rpc_watch_tools used to call MeshNode::watch_tools, which
// spawns a tokio task, from the calling Go thread without entering the FFI
// runtime. Every WatchTools call panicked with "there is no reactor running",
// and the release profile's `panic = "abort"` turned that into the death of
// the whole process, so no Go program could watch tools at all.
func TestToolLive_WatchToolsPushesAddedTool(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// rpc is the *TypedMeshRpc from the invoke step. The watch returns the baseline.
	changes, errs, baseline, err := WatchTools(ctx, rpcA, WatchOptions{})
	if err != nil {
		t.Fatalf("WatchTools: %v", err)
	}
	if _, ok := findTool(baseline, "watched_tool"); ok {
		t.Fatalf("baseline already lists watched_tool: %+v", baseline)
	}

	desc, err := DescriptorFor(ToolOptions{Name: "watched_tool", Tags: []string{"demo"}})
	if err != nil {
		t.Fatalf("DescriptorFor: %v", err)
	}
	handle, err := RegisterTool[docWebSearchArgs, docWebSearchReply](rpcB, desc,
		func(args docWebSearchArgs) (docWebSearchReply, error) { return docWebSearchReply{}, nil },
	)
	if err != nil {
		t.Fatalf("RegisterTool: %v", err)
	}
	defer handle.Close()
	announceTools(t, b, desc)

	reannounce := time.NewTicker(time.Second)
	defer reannounce.Stop()
	deadline := time.After(30 * time.Second)
	var added ToolListChange
	var seen []ToolListChange
wait:
	for {
		select {
		case c, ok := <-changes: // pushed on fold mutation
			if !ok {
				t.Fatalf("changes closed before watched_tool was added (seen %+v)", seen)
			}
			seen = append(seen, c)
			if c.Type == "added" && c.Descriptor.ToolID == "watched_tool" {
				added = c
				break wait
			}
		case err := <-errs:
			if err != nil {
				t.Fatalf("watch error: %v", err)
			}
		case <-reannounce.C:
			announceTools(t, b, desc)
		case <-deadline:
			t.Fatalf("no \"added\" change for watched_tool within 30s (seen %+v)", seen)
		}
	}
	if added.Descriptor.NodeCount < 1 {
		t.Fatalf("added change NodeCount = %d, want >= 1: %+v", added.Descriptor.NodeCount, added)
	}

	// ctx cancel stops the watcher: the change channel closes.
	cancel()
	closed := time.After(10 * time.Second)
	for {
		select {
		case _, ok := <-changes:
			if !ok {
				return
			}
		case <-closed:
			t.Fatal("changes channel did not close within 10s of ctx cancel")
		}
	}
}
