// What the drop counters actually tell you (Go).
//
// Run: go run observe.go
//
// THE POINT OF THIS FILE, AND IT IS NOT WHAT YOU EXPECT.
//
// The usual advice — "backpressure is silent, so watch EventsDropped" — is
// wrong for the one mode where it matters most, and that mode is the default.
//
// EventsDropped sits at the producer boundary: it counts what the bus refused
// from you, not what was lost after it was accepted.
//
//   - DropOldest (the default) evicts to make room, so ingesting always
//     succeeds and EventsDropped never moves. The loss shows only in
//     EventsEvicted.
//   - DropNewest and FailProducer refuse the producer instead, so the ingest
//     call and EventsDropped both see it.
//
// The events go in as one batch, which the shard takes without letting its
// drain worker in, so the buffer overflows every time. Ingested one by one,
// they race the worker, which may keep up and lose nothing. The exact counts
// still differ between bindings: the shape is what matters.
//
// TWO GO NAMING TRAPS:
//
//   - The struct does NOT use the C header's snake_case names. It is
//     EventsIngested / EventsDropped. The JSON tags carry snake_case; the Go
//     fields do not.
//   - The batch counter is BatchesDispatched. It first shipped misspelled as
//     BatchesDispathed (missing the second 'c'); that name is still there as
//     a deprecated alias carrying the same value, so old code keeps compiling.
//     A module release from before the fix has only the misspelled field.
package main

import (
	"fmt"
	"log"

	"github.com/ai-2070/net/go"
)

func measure(mode string) {
	// RingBufferCapacity must be a power of two and >= 1024 — both enforced at
	// construction, and neither is caught by the compiler.
	bus, err := net.New(&net.Config{
		NumShards:          1,
		RingBufferCapacity: 1024,
		BackpressureMode:   mode,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer bus.Shutdown()

	// IngestRawBatch returns how many the bus took; it has no error to check.
	events := make([]string, 20000)
	for i := range events {
		events[i] = fmt.Sprintf(`{"seq":%d}`, i)
	}
	refused := len(events) - bus.IngestRawBatch(events)

	// Stats returns (*Stats, error) in Go — the other bindings return the
	// struct directly.
	stats, err := bus.Stats()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%-14s ingested=%-6d dropped=%-6d evicted=%-6d batches=%-6d refused=%d\n",
		mode, stats.EventsIngested, stats.EventsDropped, stats.EventsEvicted,
		stats.BatchesDispatched,
		refused)
}

func main() {
	fmt.Println("20,000 events into a 1024-slot buffer, nothing consuming:")
	fmt.Println()
	// Either casing parses: "DropOldest" and "drop_oldest" are the same thing.
	// An unrecognised value is rejected outright rather than defaulting.
	for _, mode := range []string{"DropOldest", "DropNewest", "FailProducer"} {
		measure(mode)
	}
	fmt.Println()
	fmt.Println("DropOldest tells the producer nothing — and it is the default.")
	fmt.Println("Watch evicted. The other two refuse, so ingest and dropped agree.")
}
