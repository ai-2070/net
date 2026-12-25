# GPU federation on separate machines

Status: built, 2026-12-25; not yet run on Windows or a real GPU. Follows `GPU_FEDERATION_PLAN.md`.

**Goal:** Net carries inference traffic between two Windows 11 PCs on a LAN (vLLM on one, LM Studio on the other). Today every node runs in one process, which reaches the servers over plain HTTP.

## Programs

All three are modes of `net-gpu-ingress` in `examples/gpu-federation`. The current all-in-one mode stays.

- `init DIR SITE=HOST:PORT...` creates the organization and writes one secret file per site and one for the ingress. It never overwrites a file.
- `site FILE --model NAME --server URL SERVER_MODEL SLOTS` runs next to a server and reaches it on localhost, so the server need not be open to the LAN.
- `ingress FILE --model NAME --listen ADDRESS` serves the HTTP endpoint and dials every site.

## Steps

1. **Split credentials from assembly** in `federation.rs`: a `Pass` holds one node's identity, network key, membership, audience and dispatcher grant. `Site::join` and `Ingress::join` stand alone; `Federation` uses the same code.
2. **Add the three modes** and a router that takes a lone ingress. A site announces its real GPU name (`--gpu`), not the simulated "H100".
3. **Start in any order.** The ingress keeps dialing with `keep_attached_via`, and a site keeps its identity, key and boot counter in a directory beside its file.
4. **Write the Windows guide** in the README: PowerShell commands, the inbound UDP firewall rule on each site, copying the files safely.
5. **Fix one flaky test:** `test_v2_serial_sender_sees_backpressure_on_slow_receiver` assumes nothing else holds the node at shutdown. It also fails on `master`.

## Checks

- Three real processes on one machine with stand-in servers: ingress started first, a site joining late, a site killed and restarted, a long prompt and a long answer.
- The 26 live federation tests, the example's own tests and the SDK suite. The chat benchmark must not slow down.
- Not testable here: Windows itself and a real GPU. The first run at home covers both.

## Results

Separate processes on one Mac, ten runs of `tests/nodes.rs`:

- A site is used about 0.8 s after it starts, with the ingress already waiting.
- A killed site is used again 0.8 to 2.4 s after it restarts, the ingress after 0.3 to 0.4 s.
- The chat benchmark is unchanged: p95 449 ms and p99 4,023 ms, against 441 and 4,143.

## Limits

- Grants last at most 30 days, so `init` has to be run again after that.
- The site list is fixed when `init` runs. A changed address means editing the ingress file.
- The files are secrets: whoever holds one is that node.

## Later

Measure each server's real speed instead of announcing a fixed one, and raise the 8 KB limit on protected requests in Net itself.
