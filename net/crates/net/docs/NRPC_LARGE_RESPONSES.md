# nRPC frames larger than one packet

Requests, unary responses and stream items in either direction may have a body
of up to 4 MiB (`MAX_RPC_BODY_LEN`). A mesh packet carries about 8 KB, so nRPC
cuts a larger frame and puts it together again. One `send` arrives as one item
and spends one flow-control credit, whatever its size. A body over the limit is
refused where it is sent, with `RpcError::Codec`; a handler's response over the
limit reaches its caller as an `Internal` error.

A frame that fits one packet is sent as it always was.

## On the wire

The format is `net_wire::rpc_fragment`, used by the native node and the browser
leaf. Every nRPC frame starts with a 24-byte event prefix, whose first byte is
the dispatch code, and an 8-byte route. A fragment frame is:

| bytes | field |
|---|---|
| 32 | the original frame's prefix, with dispatch code `0x17` |
| 1 | the original dispatch code |
| 4 | item number |
| 4 | total: bytes of the original frame after its prefix |
| 4 | offset of this slice in them |
| rest | the slice |

Integers are little-endian. Every slice but the last has the full 8,059 bytes.

nRPC streams are reliable and ordered, so a receiver only appends. A gap, a
repeat, a changed total or a slice of the wrong length ends the call. A new item
number at offset 0 means that the sender gave up the previous item. The rest of
an item that was given up is ignored.

`tests/cross_lang_nrpc/golden_vectors_large_frame.json` pins the layout and is
checked by the Rust, Node, Python and Go suites.

## What a receiver holds

A frame is bound to the session it began on: its sender sends no part of it on
another session, and the receiver drops it when that session ends.

| | for one peer | in total |
|---|---|---|
| a service: arriving | 32 MiB | 256 MiB |
| a service: complete, until its handler is done with it | 64 MiB | 512 MiB |
| a caller: replies arriving | 128 MiB | 512 MiB |
| a browser leaf: arriving | 16 MiB | 64 MiB |
| a leaf built with `compact-buffers`: arriving | 32 KiB | 64 KiB |

The whole size is claimed with the first slice. Without room the call ends with
`Backpressure`. An arriving frame is dropped when its call is cancelled or ends,
and when no slice of it has come for 40 seconds.

Complete items in a caller's own stream queue are not in this table. They are
bounded by the stream's window, which counts items: a caller that asks for large
items should set a window to match.

A browser that has not enrolled may not send fragments to an anchor.

## Protected services

A caller is admitted over the whole request, since its signature covers the
body. Until then it could make a provider hold up to 4 MiB, so a provider also
checks the credentials once the request's headers are in: the caller's subnet
where the service names some, membership, grants, revocation, expiry and the rate
limit. A caller refused there is told at once, and the rest of its request is
ignored. This early check only refuses. It takes
no replay slot, checks no call signature and starts nothing; the full admission
still runs, against the authority and the revocations of that moment.

A proof is valid for at most 30 seconds, and the SDK makes it valid for 15. It has
to be valid when the first packet of a request arrives. The rest may take longer,
until 5 minutes after the proof expired: that is as long as a provider remembers
the calls it has answered. A browser leaf that serves makes the same early check.

## Sending

Each packet waits for the stream's window by itself. A request or an item gives
up when the window has let nothing through for 30 seconds, or at the call's
deadline.

A large unary response is sent by its handler's own task, so it holds up no
other response. A node sends eight at a time (`LARGE_RESPONSE_PUMP_SLOTS`), and
one that finds the window full for a second lets another have its turn. It has
until the request's deadline, and at most 120 seconds. Large stream items take
turns with the other responses of their service, each stream in order. A node
holds up to 256 MiB of large responses and items that wait to be sent
(`LARGE_RESPONSES_HELD_KIB`); past that the caller gets `Backpressure`.

An error that stands in for a response carries the header `nrpc-handler-ran`,
and the default retry policies do not retry a call that failed with it.
