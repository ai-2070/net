// Package net — declarative views.
//
// A view is a keyed read model over a channel of JSON events. It is
// described as data (a config naming a key and a set of reducers) and
// folded inside the Rust core; no Go code runs inside the fold.
//
//	orders, err := net.OpenView(redex, "app/orders", origin, map[string]any{
//		"key": "/order",
//		"fields": map[string]any{
//			"status": map[string]any{"op": "last", "path": "/status"},
//			"total":  map[string]any{"op": "sum", "path": "/amount"},
//		},
//	}, false)
//	seq, err := orders.Ingest(map[string]any{"order": "o1", "status": "placed", "amount": 40})
//	err = orders.WaitForToken(orders.Token(seq), time.Second)
//	row, ok, err := orders.Get("o1") // {"status":"placed","total":40}
package net

/*
#include "net.h"
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"time"
	"unsafe"
)

// ViewStats is what a view has counted about the events it could not
// apply. Under the default `"on_error": "skip"` these counters are the
// only trace a bad event leaves.
type ViewStats struct {
	// Applied counts events that matched the view and resolved a key,
	// whether or not they changed a field. A delete counts.
	Applied uint64 `json:"applied"`
	// PayloadErrors counts events whose payload was not JSON, or failed
	// its checksum.
	PayloadErrors uint64 `json:"payload_errors"`
	// KeyErrors counts events whose key did not resolve to a string or
	// an integer.
	KeyErrors uint64 `json:"key_errors"`
	// TypeErrors counts field updates skipped for a value of the wrong
	// type.
	TypeErrors uint64 `json:"type_errors"`
	// OverflowErrors counts field updates skipped because a count or sum
	// would overflow.
	OverflowErrors uint64 `json:"overflow_errors"`
	// CapDrops counts values a full `set` field had no room for.
	CapDrops uint64 `json:"cap_drops"`
	// LastErrorSeq is the sequence of the most recent event counted
	// above; nil when there has been none.
	LastErrorSeq *uint64 `json:"last_error_seq"`
}

// ViewRow is one row of a view with its key (one string per key
// component). Row is the row's JSON object.
type ViewRow struct {
	Key []string        `json:"key"`
	Row json.RawMessage `json:"row"`
}

// ViewListOptions selects the rows List returns.
type ViewListOptions struct {
	// Prefix keeps rows whose key starts with these components.
	Prefix []string `json:"prefix,omitempty"`
	// After resumes strictly after this key: pass the last key of the
	// previous page.
	After []string `json:"after,omitempty"`
	// Limit caps the number of rows; zero is no limit.
	Limit int `json:"limit,omitempty"`
}

// ViewAdapter is a handle to an open view.
type ViewAdapter struct {
	mu      sync.RWMutex
	handle  *C.net_view_adapter_t
	origin  uint64
	channel uint64
}

// viewConfigJSON renders a view config as JSON text. A string, []byte
// or json.RawMessage is taken to be JSON already; anything else is
// marshalled.
func viewConfigJSON(config any) (string, error) {
	switch c := config.(type) {
	case string:
		return c, nil
	case []byte:
		return string(c), nil
	case json.RawMessage:
		return string(c), nil
	}
	data, err := json.Marshal(config)
	if err != nil {
		return "", fmt.Errorf("marshal view config: %w", err)
	}
	return string(data), nil
}

// viewOpenError turns an open call's code and optional message into an
// error, and frees the message.
func viewOpenError(code C.int, msg *C.char) error {
	err := cortexErrorFromCode(code)
	if msg == nil {
		return err
	}
	text := C.GoString(msg)
	C.net_free_string(msg)
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %s", err, text)
}

func newViewAdapter(out *C.net_view_adapter_t, origin uint64) (*ViewAdapter, error) {
	var channel C.uint64_t
	if err := cortexErrorFromCode(C.net_view_channel_hash(out, &channel)); err != nil {
		C.net_view_adapter_free(out)
		return nil, err
	}
	v := &ViewAdapter{handle: out, origin: origin, channel: uint64(channel)}
	runtime.SetFinalizer(v, (*ViewAdapter).free)
	return v, nil
}

// OpenView opens a view on channel, replaying what is already in it.
// It returns once the view has caught up, so a query straight after
// sees the whole log.
//
// config is the view description: a map or struct to marshal, or JSON
// text (string, []byte, json.RawMessage). A config the core rejects
// returns an error wrapping ErrInvalidJSON that says what is wrong.
func OpenView(redex *Redex, channel string, originHash uint64, config any, persistent bool) (*ViewAdapter, error) {
	configJSON, err := viewConfigJSON(config)
	if err != nil {
		return nil, err
	}
	cChannel := C.CString(channel)
	defer C.free(unsafe.Pointer(cChannel))
	cConfig := C.CString(configJSON)
	defer C.free(unsafe.Pointer(cConfig))
	var p C.int
	if persistent {
		p = 1
	}
	redex.mu.RLock()
	defer redex.mu.RUnlock()
	if redex.handle == nil {
		return nil, ErrShuttingDown
	}
	var out *C.net_view_adapter_t
	var msg *C.char
	code := C.net_view_adapter_open(redex.handle, cChannel, C.uint64_t(originHash), cConfig, p, &out, &msg)
	if err := viewOpenError(code, msg); err != nil {
		return nil, err
	}
	return newViewAdapter(out, originHash)
}

// OpenViewFromSnapshot opens a view from a Snapshot of the same
// channel, replaying only what was appended after it. config must be
// the config the snapshot was taken under; a different one is refused.
func OpenViewFromSnapshot(
	redex *Redex, channel string, originHash uint64, config any, persistent bool,
	snapshot []byte, lastSeq uint64, hasLastSeq bool,
) (*ViewAdapter, error) {
	configJSON, err := viewConfigJSON(config)
	if err != nil {
		return nil, err
	}
	if len(snapshot) == 0 {
		return nil, fmt.Errorf("%w: empty view snapshot", ErrCortexFold)
	}
	cChannel := C.CString(channel)
	defer C.free(unsafe.Pointer(cChannel))
	cConfig := C.CString(configJSON)
	defer C.free(unsafe.Pointer(cConfig))
	var p, has C.int
	if persistent {
		p = 1
	}
	if hasLastSeq {
		has = 1
	}
	redex.mu.RLock()
	defer redex.mu.RUnlock()
	if redex.handle == nil {
		return nil, ErrShuttingDown
	}
	var out *C.net_view_adapter_t
	var msg *C.char
	code := C.net_view_adapter_open_from_snapshot(
		redex.handle, cChannel, C.uint64_t(originHash), cConfig, p,
		(*C.uint8_t)(unsafe.Pointer(&snapshot[0])), C.size_t(len(snapshot)),
		C.uint64_t(lastSeq), has, &out, &msg)
	if err := viewOpenError(code, msg); err != nil {
		return nil, err
	}
	return newViewAdapter(out, originHash)
}

func (v *ViewAdapter) free() {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.handle != nil {
		C.net_view_adapter_free(v.handle)
		v.handle = nil
		runtime.SetFinalizer(v, nil)
	}
}

// Close stops the view's fold task and releases the handle.
// Idempotent. Two-phase, like (*TasksAdapter).Close.
func (v *ViewAdapter) Close() error {
	v.mu.RLock()
	if v.handle == nil {
		v.mu.RUnlock()
		return nil
	}
	code := C.net_view_adapter_close(v.handle)
	v.mu.RUnlock()

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.handle == nil {
		return cortexErrorFromCode(code)
	}
	C.net_view_adapter_free(v.handle)
	v.handle = nil
	runtime.SetFinalizer(v, nil)
	return cortexErrorFromCode(code)
}

// Ingest appends one event, marshalled to JSON. It returns the
// event's sequence.
func (v *ViewAdapter) Ingest(event any) (uint64, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return 0, fmt.Errorf("marshal view event: %w", err)
	}
	return v.IngestJSON(string(data))
}

// IngestJSON appends one event given as JSON text. Text that is not
// JSON returns ErrInvalidJSON and does not reach the log.
func (v *ViewAdapter) IngestJSON(payload string) (uint64, error) {
	cPayload := C.CString(payload)
	defer C.free(unsafe.Pointer(cPayload))
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return 0, ErrShuttingDown
	}
	var seq C.uint64_t
	code := C.net_view_ingest(v.handle, cPayload, &seq)
	return uint64(seq), cortexErrorFromCode(code)
}

// viewKeyJSON renders a row key as the C string the ABI takes: nil for
// a view without a key, otherwise a JSON array of strings. The caller
// frees a non-nil result.
func viewKeyJSON(key []string) (*C.char, error) {
	if len(key) == 0 {
		return nil, nil
	}
	data, err := json.Marshal(key)
	if err != nil {
		return nil, fmt.Errorf("marshal view key: %w", err)
	}
	return C.CString(string(data)), nil
}

// takeJSON copies a JSON out-parameter into Go memory and frees it.
func takeJSON(out *C.char, outLen C.size_t) ([]byte, error) {
	defer C.net_free_string(out)
	return copyCBuf(unsafe.Pointer(out), uint64(outLen))
}

// Get returns the row at key as a JSON object. ok is false when there
// is no such row. Pass one string per key component, and none for a
// view without a key.
func (v *ViewAdapter) Get(key ...string) (row json.RawMessage, ok bool, err error) {
	cKey, err := viewKeyJSON(key)
	if err != nil {
		return nil, false, err
	}
	if cKey != nil {
		defer C.free(unsafe.Pointer(cKey))
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return nil, false, ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	if err := cortexErrorFromCode(C.net_view_get(v.handle, cKey, &out, &outLen)); err != nil {
		return nil, false, err
	}
	payload, err := takeJSON(out, outLen)
	if err != nil {
		return nil, false, fmt.Errorf("get: %w", err)
	}
	if string(payload) == "null" {
		return nil, false, nil
	}
	return payload, true, nil
}

// GetInto decodes the row at key into dst. ok is false, and dst is
// untouched, when there is no such row.
func (v *ViewAdapter) GetInto(dst any, key ...string) (ok bool, err error) {
	row, ok, err := v.Get(key...)
	if err != nil || !ok {
		return false, err
	}
	if err := json.Unmarshal(row, dst); err != nil {
		return false, fmt.Errorf("decode view row: %w", err)
	}
	return true, nil
}

// List returns rows in key order. A nil opts lists every row.
func (v *ViewAdapter) List(opts *ViewListOptions) ([]ViewRow, error) {
	var cOpts *C.char
	if opts != nil {
		data, err := json.Marshal(opts)
		if err != nil {
			return nil, fmt.Errorf("marshal view list options: %w", err)
		}
		cOpts = C.CString(string(data))
		defer C.free(unsafe.Pointer(cOpts))
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return nil, ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	if err := cortexErrorFromCode(C.net_view_list(v.handle, cOpts, &out, &outLen)); err != nil {
		return nil, err
	}
	payload, err := takeJSON(out, outLen)
	if err != nil {
		return nil, fmt.Errorf("list: %w", err)
	}
	var rows []ViewRow
	if err := json.Unmarshal(payload, &rows); err != nil {
		return nil, fmt.Errorf("decode view rows: %w", err)
	}
	return rows, nil
}

// Count returns the number of rows.
func (v *ViewAdapter) Count() (int, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return 0, ErrShuttingDown
	}
	var n C.uint64_t
	code := C.net_view_count(v.handle, &n)
	return int(n), cortexErrorFromCode(code)
}

// viewJSONCall runs one of the calls that return a single JSON string.
func (v *ViewAdapter) viewJSONCall(call func(h *C.net_view_adapter_t, out **C.char, n *C.size_t) C.int) ([]byte, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return nil, ErrShuttingDown
	}
	var out *C.char
	var outLen C.size_t
	if err := cortexErrorFromCode(call(v.handle, &out, &outLen)); err != nil {
		return nil, err
	}
	return takeJSON(out, outLen)
}

// Stats returns the view's error counters.
func (v *ViewAdapter) Stats() (ViewStats, error) {
	var stats ViewStats
	payload, err := v.viewJSONCall(func(h *C.net_view_adapter_t, out **C.char, n *C.size_t) C.int {
		return C.net_view_stats(h, out, n)
	})
	if err != nil {
		return stats, err
	}
	if err := json.Unmarshal(payload, &stats); err != nil {
		return stats, fmt.Errorf("decode view stats: %w", err)
	}
	return stats, nil
}

// ConfigJSON returns the view's config in canonical form: defaults
// filled in, keys sorted.
func (v *ViewAdapter) ConfigJSON() (string, error) {
	payload, err := v.viewJSONCall(func(h *C.net_view_adapter_t, out **C.char, n *C.size_t) C.int {
		return C.net_view_config_json(h, out, n)
	})
	return string(payload), err
}

// IsRunning reports whether the view's fold is running. It is false
// after Close, and after `"on_error": "stop"` halted the view.
func (v *ViewAdapter) IsRunning() bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return false
	}
	return C.net_view_is_running(v.handle) == 1
}

// Snapshot captures the view's state and the log position it reflects
// (hasLastSeq is false when no event had been folded). Restore both
// together with OpenViewFromSnapshot.
func (v *ViewAdapter) Snapshot() (state []byte, lastSeq uint64, hasLastSeq bool, err error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return nil, 0, false, ErrShuttingDown
	}
	var ptr *C.uint8_t
	var length C.size_t
	var seq C.uint64_t
	var has C.int
	code := C.net_view_snapshot(v.handle, &ptr, &length, &seq, &has)
	if e := cortexErrorFromCode(code); e != nil {
		return nil, 0, false, e
	}
	defer C.net_view_free_snapshot(ptr, length)
	state, err = copyCBuf(unsafe.Pointer(ptr), uint64(length))
	if err != nil {
		return nil, 0, false, fmt.Errorf("snapshot: %w", err)
	}
	return state, uint64(seq), has != 0, nil
}

// WaitForSeq waits until every event through seq has been folded. A
// zero timeout waits without a deadline. It returns ErrFoldStopped if
// the view halted first.
func (v *ViewAdapter) WaitForSeq(seq uint64, timeout time.Duration) error {
	timeoutMs := durationToMillisU32(timeout)
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return ErrShuttingDown
	}
	return tokenErrorFromCode(C.net_view_wait_for_seq(v.handle, C.uint64_t(seq), timeoutMs))
}

// OriginHash returns the origin this view stamps on its writes.
func (v *ViewAdapter) OriginHash() uint64 { return v.origin }

// ChannelHash returns the hash of the view's channel.
func (v *ViewAdapter) ChannelHash() uint64 { return v.channel }

// Token names the write that returned seq on this view.
func (v *ViewAdapter) Token(seq uint64) WriteToken {
	return WriteToken{OriginHash: v.origin, ChannelHash: v.channel, Seq: seq}
}

// WaitForToken is the read-your-writes wait: it returns nil once the
// write tok names is visible to Get and List. A zero timeout polls
// once.
func (v *ViewAdapter) WaitForToken(tok WriteToken, timeout time.Duration) error {
	return v.waitForToken(tok, tokenTimeoutMs(timeout))
}

// WaitForTokenContext is WaitForToken bounded by ctx.
func (v *ViewAdapter) WaitForTokenContext(ctx context.Context, tok WriteToken) error {
	return waitForTokenContext(ctx, func(ms uint32) error { return v.waitForToken(tok, C.uint32_t(ms)) })
}

func (v *ViewAdapter) waitForToken(tok WriteToken, ms C.uint32_t) error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return ErrShuttingDown
	}
	return tokenErrorFromCode(C.net_view_wait_for_token(
		v.handle, C.uint64_t(tok.OriginHash), C.uint64_t(tok.ChannelHash), C.uint64_t(tok.Seq), ms))
}

// Watch follows one row. The first value on the channel is the row as
// it is now; a further value arrives each time it changes. A nil
// value means the row is absent or was deleted. A slow reader misses
// intermediate rows but always ends on the latest.
//
// Both channels close when ctx is done, or once the view's fold stops
// (Close, or "on_error": "stop") and the consumer has taken any value
// already queued. A consumer that stops reading early must cancel ctx,
// or the goroutine waits on its next send.
func (v *ViewAdapter) Watch(ctx context.Context, key ...string) (<-chan json.RawMessage, <-chan error, error) {
	cKey, err := viewKeyJSON(key)
	if err != nil {
		return nil, nil, err
	}
	if cKey != nil {
		defer C.free(unsafe.Pointer(cKey))
	}
	v.mu.RLock()
	if v.handle == nil {
		v.mu.RUnlock()
		return nil, nil, ErrShuttingDown
	}
	var cursor *C.net_view_watch_t
	code := C.net_view_watch(v.handle, cKey, &cursor)
	v.mu.RUnlock()
	if err := cortexErrorFromCode(code); err != nil {
		return nil, nil, err
	}

	rows := make(chan json.RawMessage, 4)
	errs := make(chan error, 1)
	go func() {
		defer func() {
			C.net_view_watch_free(cursor)
			close(rows)
			close(errs)
		}()
		for {
			if ctx.Err() != nil {
				return
			}
			var out *C.char
			var outLen C.size_t
			code := C.net_view_watch_next(cursor, 50, &out, &outLen)
			switch code {
			case 0:
				payload, perr := takeJSON(out, outLen)
				if perr != nil {
					errs <- perr
					return
				}
				var row json.RawMessage
				if string(payload) != "null" {
					row = payload
				}
				select {
				case rows <- row:
				case <-ctx.Done():
					return
				}
			case C.NET_STREAM_TIMEOUT:
			case C.NET_STREAM_ENDED:
				return
			default:
				errs <- cortexErrorFromCode(code)
				return
			}
		}
	}()
	return rows, errs, nil
}
