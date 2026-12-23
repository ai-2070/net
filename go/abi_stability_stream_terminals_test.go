package net

// Pins the stream-terminal functions and cause numbers in the header cgo
// compiles and in the one the crate ships, and what they do.

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestStreamTerminalPrototypes(t *testing.T) {
	want := map[string]string{
		"net_mesh_open_stream_terminals": "net_meshnode_t* handle, uint64_t stream_id, " +
			"net_mesh_stream_terminals_t** out_terminals",
		"net_mesh_stream_terminals_recv": "net_mesh_stream_terminals_t* terminals, " +
			"uint32_t timeout_ms, uint64_t* out_peer_node, int* out_cause",
		"net_mesh_stream_terminals_close": "net_mesh_stream_terminals_t* terminals",
		"net_mesh_stream_terminals_free":  "net_mesh_stream_terminals_t* terminals",
	}
	shipped := filepath.Join("..", "net", "crates", "net", "include", "net.go.h")
	for _, path := range []string{"net.h", shipped} {
		header, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for name, params := range want {
			found := regexp.MustCompile(name + `\(([^)]*)\);`).FindSubmatch(header)
			if found == nil {
				t.Errorf("%s does not declare %s", path, name)
				continue
			}
			if got := strings.Join(strings.Fields(string(found[1])), " "); got != params {
				t.Errorf("%s: %s takes\n  %s\nwant\n  %s", path, name, got, params)
			}
		}
	}
	if StreamSendFailed != 1 || StreamReceiveAbandoned != 2 {
		t.Errorf("causes are numbered %d and %d", StreamSendFailed, StreamReceiveAbandoned)
	}
}

// A reliable send that nobody acknowledges, and then a close: the send half
// has failed, and the watcher hears of it once.
func TestStreamTerminalsReportAFailedSend(t *testing.T) {
	a, b, cleanup := meshHandshakePair(t)
	defer cleanup()
	const id = 0x4000_0000_0000_00E7
	terminals, err := a.OpenStreamTerminals(id)
	if err != nil {
		t.Fatal(err)
	}
	defer terminals.Close()
	if _, err := a.OpenStreamTerminals(id); !errors.Is(err, ErrStreamOccupied) {
		t.Fatalf("second watcher: want ErrStreamOccupied, got %v", err)
	}
	peer := b.NodeID()
	stream, err := a.OpenStream(peer, id, StreamConfig{Reliability: "reliable"})
	if err != nil {
		t.Fatal(err)
	}
	if none, err := terminals.Recv(20 * time.Millisecond); none != nil || err != nil {
		t.Fatalf("an open stream: %v, %v", none, err)
	}
	if err := b.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send([][]byte{[]byte("never acknowledged")}); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	got, err := terminals.Recv(10 * time.Second)
	if err != nil || got == nil {
		t.Fatalf("recv: %v, %v", got, err)
	}
	if *got != (StreamTerminal{PeerNodeID: peer, StreamID: id, Cause: StreamSendFailed}) {
		t.Fatalf("got %+v", *got)
	}
	if again, err := terminals.Recv(200 * time.Millisecond); again != nil || err != nil {
		t.Fatalf("told twice: %v, %v", again, err)
	}
	terminals.Close()
	if none, err := terminals.Recv(time.Hour); none != nil || err != nil {
		t.Fatalf("closed: %v, %v", none, err)
	}
}
