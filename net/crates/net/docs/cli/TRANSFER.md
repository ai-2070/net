# `net transfer` — operator guide

`net transfer` moves content-addressed blobs and whole directory trees
between mesh nodes over the substrate's reliable, fair-scheduled stream
transport (`net_sdk::transport`). It is the operator-grade CLI surface
over the same primitives the SDK exposes — peer discovery, stream
management, fairscheduling, and atomic directory reconstruction are
handled by the substrate; the CLI surfaces the controls.

> Binary name: the CLI ships as `net-mesh`. Examples below use
> `net transfer …` for brevity; substitute your installed binary name.

---

## 1. Quick reference

| Verb | Direction | What it does |
|------|-----------|--------------|
| `recv-blob` | pull | Fetch one blob from a holder and write it to `--out`. |
| `send-blob` | publish | Compute a blob's content reference; optionally stage bytes to a store. |
| `recv-dir`  | pull | Reconstruct a directory tree atomically under `--out`. |
| `send-dir`  | publish | Compute a directory's manifest reference; optionally stage it. |
| `ls`        | inspect | List a holder's in-flight (incoming) transfers. |
| `status`    | inspect | Show one transfer's detail by stream id. |
| `cancel`    | action  | Cancel one in-progress transfer by stream id. |

`recv-*` **and** `ls` / `status` / `cancel` connect to a holder and
therefore take **remote-attach** flags (same as `net aggregator`):
`--node-addr <IP:PORT>`,
`--node-pubkey <HEX>`, `--node-id <N>`, `--psk-hex <HEX>`. Each can be
defaulted in your profile (`node_addr` / `node_pubkey` / `node_id` /
`psk_hex`); the CLI flag wins when both are set.

All verbs honour the global `--output (json|yaml|ndjson|table|text)`.
JSON goes to stdout; the progress spinner (recv verbs, TTY only) and
diagnostics go to stderr, so `--output json | jq` stays clean.

---

## 2. Content references

A blob/directory is named by a **content reference** (`BlobRef`). The CLI
accepts two forms wherever a `--blob-ref` / `--remote-ref` is required:

- **32-byte hex hash** — names a single-chunk (`Small`) blob. Convenient
  but only valid when the content fits in one chunk (≤ 4 MiB).
- **Full encoded `BlobRef` hex** — works for any content (single-chunk,
  multi-chunk manifest, or directory manifest). This is what `send-blob`
  / `send-dir` print as `blob_ref` / `remote_ref`.

`send-blob` additionally prints `hash` (the bare 32-byte form) when the
content is a single chunk, so you can copy the short form when it applies.

---

## 3. Common flows

### Publish-and-fetch a single blob

There is no `push` — the model is *publish-and-fetch*. The publisher
makes content available; peers fetch by reference.

```sh
# Publisher: compute the reference and stage the bytes into a store a
# serving node is rooted at.
$ net transfer send-blob ./payload.bin --store /var/lib/net/blobs --output json
{
  "blob_ref": "b0b1…",         # copy this to the fetcher
  "hash": "fd58be4a…",
  "size": 204800,
  "chunks": 1,
  "staged_to": "/var/lib/net/blobs"
}

# Fetcher: pull it from the holder by reference.
$ net transfer recv-blob \
    --from <holder-node-id> \
    --blob-ref b0b1… \
    --out ./received.bin \
    --node-addr <holder-ip:port> --node-pubkey <hex> --node-id <holder-node-id> --psk-hex <hex>
{
  "peer": 12345,
  "out": "./received.bin",
  "bytes": 204800,
  "duration_secs": 0.04,
  "throughput_mib_s": 4.88
}
```

`--from` defaults to the remote-attach `--node-id`; set it explicitly only
to fetch from a different peer than the one you handshook with (e.g. via a
relay).

### Directory transfer at scale

```sh
# Publisher: build + stage the directory manifest and chunks.
$ net transfer send-dir ./node_modules --store /var/lib/net/blobs --output json
{ "remote_ref": "…", "manifest_size": 81234, "staged_to": "/var/lib/net/blobs" }

# Fetcher: reconstruct it atomically.
$ time net transfer recv-dir --from <holder> --remote-ref <hex> --out ./received
[⠋] reconstructing directory from peer 12345
{ "peer": 12345, "out": "./received", "files": 30247, "dirs": 412,
  "symlinks": 0, "bytes": 537000000, "duration_secs": 12.3,
  "throughput_mib_s": 41.6, "atomic": true }
```

`--concurrency <n>` bounds how many leaf files race for the transport at
once (default: the SDK's `DEFAULT_FETCH_CONCURRENCY`).

---

## 4. Atomicity guarantees

- **`recv-blob`** writes to a fresh `<out>.partial.<nonce>` sibling,
  created exclusively (it never truncates or follows anything already
  there), then renames it over `<out>` on success. A reader never observes
  a half-written target, and concurrent receives to the same `<out>` each
  stage into their own file — the last commit wins with an intact payload.
- **`recv-dir`** delegates to `fetch_dir`, which reconstructs into a
  sibling temp directory and atomically renames it into place
  (`FETCH_DIR_ATOMIC_PLAN.md`, commit 636d31e). On any failure it rolls
  back and **leaves the existing target unchanged**. The `atomic: true`
  field in the success output confirms the rename committed.

See `FETCH_DIR_ATOMIC_PLAN.md` for the full three-pass build +
backup-and-rollback design.

---

## 5. Failure modes + recovery

- **`<out>.partial.<nonce>` left behind (`recv-blob`)** — the fetch or the
  rename failed. The partial is *not* auto-cleaned so you can inspect it
  (each attempt leaves its own; match `<out>.partial.*`); delete it and re-run once the cause (network, disk space) is resolved.
- **`recv-dir` failure** — the target is untouched; no partial directory
  is left in place (the temp dir is cleaned up on rollback). Re-run.
- **Network drop mid-transfer** — the engine retries failed chunks within
  a transfer; a transfer that exhausts its budget surfaces as a
  non-zero exit with the substrate error. Re-run to restart.
- **Relayed `--from` fetch fails** — when `--from` names a peer *other*
  than the node you attached to, the fetch is routed through the attach
  node, which must have a route to the holder. A failure here is reported
  with a hint naming both ends (`… via attach node <N>; ensure <N> has a
  route to <holder>`); verify the relay actually peers with the holder, or
  attach directly to the holder and drop `--from`.
- **`HashMismatch`** — fetched bytes did not hash to the expected
  address. The substrate verifies every fetch, so this is a hard
  integrity failure, never silently accepted; the suspect bytes are not
  written.

### Exit codes

`net transfer` uses the shared CLI exit-code table: `0` success, `2`
invalid arguments (bad ref, missing remote-attach flag), `3` SDK/substrate
error (fetch failed, hash mismatch, store error), `6` connection failure.

---

## 6. `ls` / `status` / `cancel` — transfer introspection

These query a holder's transfer engine over the mesh via the
`blob.transfers` RPC (remote-attach, same flags as `recv-*`). They report
the holder's **requester-side, in-flight** transfers — what that node is
currently *fetching*. Serving tasks (bytes the node hands out to others)
are fire-and-forget and not tracked, so they don't appear.

```sh
# What is this holder currently fetching?
$ net transfer ls --node-addr <ip:port> --node-pubkey <hex> --node-id <N> --psk-hex <hex>
{ "transfer_count": 1, "transfers": [
    { "transfer_id": 2305843..., "peer": 884, "hash": "9f3c…",
      "bytes_received": 1048576, "total_bytes": 4194304 } ] }

# Detail / cancel one transfer by its stream id (the `transfer_id` above):
$ net transfer status 2305843009213693952 --node-addr … --psk-hex …
{ "transfer_id": 2305843009213693952, "found": true, "transfer": { … } }

$ net transfer cancel 2305843009213693952 --node-addr … --psk-hex …
{ "transfer_id": 2305843009213693952, "cancelled": true }
```

`cancel` drops the pending entry on the holder, failing its awaiting
fetch. `status`/`cancel` return `found: false` / `cancelled: false` when
no transfer with that id is pending — and **exit `0` in that case**: a
no-op is not an error. Script against the `found` / `cancelled` field, not
the exit code (a non-zero exit means the RPC itself failed — no route,
timeout, or the engine isn't installed). The serving node must install the
RPC (`transport::serve_blob_transfer_rpc_with_policy`, or a daemon that
does).

### Authorization: naming your operators

`blob.transfers` is an operator surface, not a public one. `ls` and
`status` disclose in-flight stream ids, holder identities and expected
content hashes; `cancel` fails the *owner's* fetch. Completing the mesh
handshake proves PSK possession and nothing about operator intent, so
the holder decides who may drive these verbs — and by default that is
nobody:

```rust
serve_blob_transfer_rpc_with_policy(&mesh, adapter,
    TransferAdminPolicy::operators([ops_node_id]))?;
```

`ops_node_id` is a mesh `node_id`, which is derived from an operator
identity. The whole workflow:

```sh
# 1. Create an operator identity (0600, owner-only).
net-mesh identity generate --out ~/.config/net-mesh/operator.toml

# 2. Read the node id it derives.
net-mesh identity show ~/.config/net-mesh/operator.toml --output json
#   { ..., "node_id_hex": "0x1a2b3c4d5e6f7788", ... }

# 3. Name that id on the holder (above, or `operators = [...]` in an
#    aggregator daemon config).

# 4. Attach WITH the identity. Without --identity the CLI comes up
#    anonymous with a fresh node id every run, and an allowlist will
#    refuse it.
net-mesh transfer ls --identity ~/.config/net-mesh/operator.toml   --node-addr ... --node-pubkey ... --node-id ... --psk-hex ...
```

Two things worth knowing:

- **`--identity` is what makes the id stable.** It is also what the CLI
  signs admin commits with, so one file covers both.
- **Two concurrent invocations sharing one identity share one
  `node_id`**, and the daemon's peer map is keyed on it — the second
  attach displaces the first. Give unattended automation its own
  identity rather than reusing a human operator's.

A refused call exits non-zero and says `not authorized`, so a
misconfigured allowlist is distinguishable from a network fault.

---

## 7. Performance notes

The transport is fair-scheduled: a bulk directory pull is multiplexed
against other traffic so it can't starve interactive streams. Throughput
is largely invariant to file *count* — 30k small files reconstruct at a
rate comparable to one large file of the same total size, because the
fetch concurrency keeps the transport saturated regardless of how the
bytes are partitioned. The `recv-dir` summary reports
`throughput_mib_s` for the run.

On Linux the receiving node's socket buffer is limited by
`net.core.rmem_max`, often to about 200 KiB. Many transfers at once on a fast
link overrun it, and what is lost is sent again. Raise the limit to 4 MiB
(`sysctl -w net.core.rmem_max=4194304`), which is what a node asks for.
A node with `CAP_NET_ADMIN` has that buffer without it. Relays need it most:
all that crosses one arrives at one socket.

A node sends datagrams that the network takes whole, so this does not concern it
unless that was turned off, or the sending node is older than 0.52. A full packet
is then 8 KB. On an Ethernet of 1,500-byte frames that is
six IP fragments, and Linux keeps the rest of a datagram that lost one for 30 s,
in at most 4 MiB. Some 360 lost datagrams fill that. Then every larger datagram
to that host is dropped until the old ones time out, transfers stop, and streams
fail, while small calls still work. `ReasmFails` in `/proc/net/snmp` counts up
when it happens. If the network loses packets at all, give up on such a datagram
sooner and make room for more:

```bash
sysctl -w net.ipv4.ipfrag_time=1 net.ipv4.ipfrag_high_thresh=67108864
```

Small datagrams cost more processor time per byte. On a fast network that never
loses packets, a program that uses the SDK can have the large ones back with
`MeshBuilder::find_datagram_size(false)`. The CLI has no option for it.

### Memory use

`send-blob` and `recv-blob` **stream to and from disk** — they never hold
the whole blob in memory. `recv-blob` writes each verified chunk to
its `<out>.partial.<nonce>` staging file in order, with up to eight chunks
(32 MiB) on their way or waiting for their turn; `send-blob` reads the source (file or
stdin) one chunk at a time, hashing and (with `--store`) persisting each
before reading the next. The store keeps its recently used chunks open, up
to 64 of them or 64 MiB, so peak memory for a send is roughly **one chunk**
(4 MiB) plus that, and the practical size ceiling for a single file is free disk, not RAM.

The one hard bound that remains is **per chunk**: the receiver rejects any
single chunk whose declared length exceeds `TRANSFER_MAX_CHUNK_BYTES`
(16 MiB), guarding against a misbehaving holder. Normal chunks are 4 MiB.

`send-dir` / `recv-dir` likewise don't buffer the whole tree — they
content-address and fetch leaf files individually, bounded by
`--concurrency` (recv side), so peak memory tracks a handful of in-flight
leaves rather than the total transfer size: at most 32 MiB of chunks for
`recv-dir`, whatever the size of a leaf, and one chunk for each of the few
leaves `send-dir` reads at once. Without `--store`, `send-dir` hashes the
tree and keeps nothing.

---

## 8. Scope (what this is not)

Per `TRANSFER_CLI_PLAN.md`, deliberately out of scope:

- **`push`** (initiate a transfer to a remote target). Receiver-consent
  flows aren't exposed at this layer; the publish-and-fetch model covers
  operational use.
- **Bandwidth control flags** — the fairscheduler handles fairness
  automatically.
- **Resumable-across-restart transfers** beyond the engine's in-transfer
  retry.
- **Multi-source / swarming fetches.**
