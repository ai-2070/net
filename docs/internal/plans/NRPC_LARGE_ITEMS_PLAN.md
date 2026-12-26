# nRPC large requests and stream items

Status: implemented, 2026-12-26. The contract is in [`NRPC_LARGE_RESPONSES.md`](../../../net/crates/net/docs/NRPC_LARGE_RESPONSES.md).

## Problem

An nRPC frame has to fit one packet: `MAX_PAYLOAD_SIZE`, 8,108 bytes. Since
2026-09 a unary **response** may be larger and is split
([`NRPC_LARGE_RESPONSES.md`](../../../net/crates/net/docs/NRPC_LARGE_RESPONSES.md)).
Everything else may not:

| Frame | Over one packet before this |
|---|---|
| Unary response | split, up to 1 MiB |
| Unary request | the call fails, nothing is sent |
| Item from caller (first REQUEST, REQUEST_CHUNK) | `send` fails, nothing is sent |
| Item from provider (streaming RESPONSE) | the chunk is not sent and the call ends with an error |

The failures are reported, but the limit is much lower than the API suggests:
`MAX_RPC_ITEM_BYTES` is 4 MiB. Applications work around it one at a time.
`examples/gpu_federation` cuts prompts and answers into 3,000-byte pieces, and
`examples/agent_swarm` cuts messages into 1,000-byte ones, because JSON escaping
and the admission proof take an unknown share of the packet. Expelling 500
members in one `net.org.floor.apply` request failed for the same reason: 18,243
bytes.

## Design

Split below the RPC API. One `send` is one item at the receiver, whatever its
size up to a limit. One mechanism carries every nRPC frame; the separate one for
unary responses (request flag bit 6, header `nrpc-response-fragment-v1`) is
removed. There is no negotiation: old peers are not supported.

### Wire

A frame that fits one packet is unchanged. A larger one is cut into
`DISPATCH_RPC_FRAGMENT` (`0x17`) frames. Each keeps the original's event prefix
and route, then carries, little-endian:

| Field | Size | |
|---|---|---|
| dispatch | `u8` | the original frame's dispatch code |
| item | `u32` | tells one item of a call from the next |
| total | `u32` | bytes of the original after its prefix and route |
| offset | `u32` | where this slice starts |

The rest is the slice, always as large as the packet allows except the last.
The codec is `net_wire::rpc_fragment`, used by the core and the browser leaf, so
there is one definition. The transport's own fragment groups cannot do this:
their offset is a `u16`, which stops at 64 KiB.

### Rules

1. The largest body is 4 MiB (`MAX_RPC_BODY_LEN`) for requests, items and
   responses.
2. An item takes **one** flow-control credit, not one for each fragment.
3. nRPC streams are reliable and ordered, so slices are appended. A gap, a wrong
   length, a changed total or a nested fragment ends the call. A new item number
   at offset 0 means that the sender gave up on the previous item.
4. The claimed total is charged to a budget for the peer and for the node at the
   first fragment. Memory is allocated as slices arrive, never from the claim.
5. The charge stays with the assembled frame until its handler has taken the
   item, or for an opening request until the handler returns.
6. A partial item belongs to its call and its session. A cancel, a refusal, a
   lost session or 40 s without a slice drops it. The handler never sees it.
7. Fragments stay on the call's session and are never sent through a roster.
8. Frames of different calls interleave on a stream; those of one call do not.
9. A provisional browser session may not send fragments.

### Requests and admission

A protected call's proof signs a digest of the whole request, so the provider
cannot check that before it has all of it. Until then a caller holds memory
without being admitted. So:

- as soon as the headers are complete, before the body is, the provider checks
  everything that does not depend on the body: membership, floors, grants, the
  member binding, expiry. A revoked caller is refused there and its memory freed;
- the whole admission, in its existing order, then runs over the assembled
  request, against the state at that time. The early check admits nothing;
- requests still being assembled have a smaller budget of their own.

## Slices

1. Codec in `net-mesh-wire`, with golden vectors in `tests/cross_lang_nrpc/`.
2. Sending: every publish path cuts.
3. Receiving: caller side, provider side, budgets.
4. The early check of a protected opening.
5. The browser leaf, and the Node, Python and Go vector tests.
6. Remove the cutting from `gpu_federation` and `agent_swarm`.

## Decided (2026-12-26)

1. One limit, 4 MiB, for requests, items and unary responses.
2. All slices land in one PR, the admission change included.
3. No backwards compatibility.
