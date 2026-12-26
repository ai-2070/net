// Live coverage for the JSON-typed org serving calls the docs page shows
// (web/src/content/docs/guides/private-capabilities.md): ServeOrg + OrgCall,
// ServeOrgStreaming, ServeOrgClientStream (+ TypedRequestStream) and
// ServeOrgDuplex.
//
// These ride org_test.go's live scenario helpers (setupGrantedLive /
// setupSameOrgLive): artifacts minted by Rust's `gen_org_scenario` /
// `gen_subnet_scenario`, two real nodes, an admitted caller. Like their
// bytes-level siblings (TestLive*FromAGeneratedScenario) they are gated on
// RUN_INTEGRATION_TESTS=1, and the helpers shell out to `cargo run` to mint
// the scenario (credentials expire, so there is no committed fixture); they
// skip when no Rust toolchain is reachable.
//
// The handlers are the page's handlers, shape for shape; the callers use
// the OrgClient surface the page pairs them with (OrgCall for unary, the
// bytes-level CallStreaming / CallClientStream / CallDuplex for streams).

package net

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

type docGetCustomer struct {
	ID string `json:"id"`
}

type docCustomerRecord struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type docPrompt struct {
	Text string `json:"text"`
}

type docBlobChunk struct {
	Data []byte `json:"data"`
}

type docAccepted struct {
	Total int `json:"total"`
}

type docMsg struct {
	Text string `json:"text"`
}

type docReply struct {
	Echo string `json:"echo"`
	N    int    `json:"n"`
}

// private-capabilities.md: ServeOrg's typed handler gets the verified
// OrgCaller and the decoded request; OrgCall marshals both ways.
func TestLiveTypedServeOrgAndOrgCall(t *testing.T) {
	skipIfNotEnabled(t)
	p := setupGrantedLive(t)

	handle, err := ServeOrg[docGetCustomer, docCustomerRecord](
		p.provider,
		p.service,
		OrgAccessGranted,
		func(caller OrgCaller, req docGetCustomer) (docCustomerRecord, error) {
			// Every field on `caller` was verified by the admission engine
			// before this handler ran. None of it is caller-claimed.
			p.facts.record(caller)
			return docCustomerRecord{ID: req.ID, Name: "customer " + req.ID}, nil
		},
	)
	if err != nil {
		t.Fatalf("ServeOrg: %v", err)
	}
	defer handle.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var customer docCustomerRecord
	convergeOrgCall(t, 60*time.Second, func() error {
		var err error
		customer, err = OrgCall[docGetCustomer, docCustomerRecord](
			ctx, p.client, p.service, docGetCustomer{ID: "c-42"},
		)
		return err
	})
	if customer != (docCustomerRecord{ID: "c-42", Name: "customer c-42"}) {
		t.Fatalf("OrgCall reply = %+v, want {c-42, customer c-42}", customer)
	}
	if ready, err := p.client.Prepare(p.service); err != nil || ready != 1 {
		t.Fatalf("Prepare = %d, %v; want the one provider ready", ready, err)
	}
	if ready, err := p.client.Prepare("no.such.service"); err != nil || ready != 0 {
		t.Fatalf("Prepare of an unserved name = %d, %v; want 0", ready, err)
	}
	p.assertCaller(t)
}

// private-capabilities.md server-streaming: emit items through
// *TypedResponseSink, then return.
func TestLiveTypedServeOrgStreaming(t *testing.T) {
	skipIfNotEnabled(t)
	p := setupGrantedLive(t)

	complete := func(req docPrompt) []string { return []string{"a", "b", req.Text} }
	chat, err := ServeOrgStreaming[docPrompt, string](
		p.provider, p.service, OrgAccessGranted,
		func(c OrgCaller, req docPrompt, sink *TypedResponseSink[string]) error {
			p.facts.record(c)
			for _, tok := range complete(req) {
				if err := sink.Send(tok); err != nil {
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("ServeOrgStreaming: %v", err)
	}
	defer chat.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var items *RpcStream
	convergeOrgCall(t, 60*time.Second, func() error {
		var err error
		items, err = p.client.CallStreaming(ctx, p.service, mustJSON(t, docPrompt{Text: "c"}))
		return err
	})
	defer items.Close()
	var got []string
	for {
		item, err := items.Recv()
		if errors.Is(err, ErrStreamDone) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		var tok string
		if err := json.Unmarshal(item, &tok); err != nil {
			t.Fatalf("decode item %q: %v", item, err)
		}
		got = append(got, tok)
	}
	if !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("streamed items = %q, want [a b c] in order", got)
	}
	p.assertCaller(t)
}

// private-capabilities.md client-streaming: drain an upload through
// *TypedRequestStream, return one terminal response. The page registers it
// OrgAccessSameOrg, so it rides the same-org scenario.
func TestLiveTypedServeOrgClientStream(t *testing.T) {
	skipIfNotEnabled(t)
	p := setupSameOrgLive(t)

	put, err := ServeOrgClientStream[docBlobChunk, docAccepted](
		p.provider, p.service, OrgAccessSameOrg,
		func(c OrgCaller, upload *TypedRequestStream[docBlobChunk]) (docAccepted, error) {
			p.facts.record(c)
			total := 0
			for {
				chunk, ok, err := upload.Recv()
				if err != nil || !ok {
					return docAccepted{Total: total}, err
				}
				total += len(chunk.Data)
			}
		},
	)
	if err != nil {
		t.Fatalf("ServeOrgClientStream: %v", err)
	}
	defer put.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var upload *ClientStreamCall
	convergeOrgCall(t, 60*time.Second, func() error {
		var err error
		upload, err = p.client.CallClientStream(ctx, p.service)
		return err
	})
	defer upload.Close()
	// The signed opening rides the first item.
	for _, data := range []string{"hello", " ", "world!"} {
		if err := upload.Send(mustJSON(t, docBlobChunk{Data: []byte(data)})); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	resp, err := upload.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	var accepted docAccepted
	if err := json.Unmarshal(resp, &accepted); err != nil {
		t.Fatalf("decode terminal %q: %v", resp, err)
	}
	if accepted.Total != 12 {
		t.Fatalf("accepted.Total = %d, want 12 (5+1+6 bytes)", accepted.Total)
	}
	p.assertCaller(t)
}

// private-capabilities.md duplex: drain *TypedRequestStream and emit through
// *TypedResponseSink on independent halves.
func TestLiveTypedServeOrgDuplex(t *testing.T) {
	skipIfNotEnabled(t)
	p := setupGrantedLive(t)

	n := 0
	reply := func(m docMsg) docReply { n++; return docReply{Echo: m.Text, N: n} }
	sess, err := ServeOrgDuplex[docMsg, docReply](
		p.provider, p.service, OrgAccessGranted,
		func(
			c OrgCaller,
			up *TypedRequestStream[docMsg],
			down *TypedResponseSink[docReply],
		) error {
			p.facts.record(c)
			for {
				msg, ok, err := up.Recv()
				if err != nil || !ok {
					return err
				}
				if err := down.Send(reply(msg)); err != nil {
					return err
				}
			}
		},
	)
	if err != nil {
		t.Fatalf("ServeOrgDuplex: %v", err)
	}
	defer sess.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var call *DuplexCall
	convergeOrgCall(t, 60*time.Second, func() error {
		var err error
		call, err = p.client.CallDuplex(ctx, p.service)
		return err
	})
	sink, stream, err := call.Split()
	if err != nil {
		t.Fatalf("Split: %v", err)
	}
	defer sink.Close()
	defer stream.Close()
	for _, text := range []string{"one", "two"} {
		if err := sink.Send(mustJSON(t, docMsg{Text: text})); err != nil {
			t.Fatalf("Send(%s): %v", text, err)
		}
	}
	if err := sink.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	var got []docReply
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, ErrStreamDone) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		var r docReply
		if err := json.Unmarshal(chunk, &r); err != nil {
			t.Fatalf("decode %q: %v", chunk, err)
		}
		got = append(got, r)
	}
	if !slices.Equal(got, []docReply{{Echo: "one", N: 1}, {Echo: "two", N: 2}}) {
		t.Fatalf("duplex replies = %+v, want [{one 1} {two 2}]", got)
	}
	p.assertCaller(t)
}
