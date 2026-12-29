---
title: Wrap an MCP Server
description: The fastest way to put a capability on the mesh is to wrap a tool you already have.
---

# Wrap an MCP Server

The fastest way to put a capability on the mesh is to wrap a tool you already
have. `net-mesh wrap` spawns an existing stdio MCP server, reads its tool list,
announces each tool as a discoverable Net capability, and translates incoming
mesh calls back into MCP `tools/call` — all without the Net core ever learning
that MCP exists.

`net-mesh wrap` publishes tools from an existing MCP server as Net capabilities.
[Net and MCP](/docs/worldview/how-net-compares#mcp-and-net) explains where the bridge fits.

## Prerequisite: a mesh to join

`net-mesh wrap` builds a real mesh node under your identity and **joins the mesh via a
peer** — so it needs at least one reachable node to join. You provide that peer's
address, Noise public key, and pre-shared key:

```
--node-addr <ip:port>   --node-pubkey <hex>   --psk-hex <psk>
```

The bootstrap peer can be a managed node: run `net-mesh up --enroll` on it,
redeem one of its links on this machine with `net-mesh join <token>`, and wrap
with `--joined <state-dir>` instead of the three flags above. A node you stand
up via the SDK (`MeshBuilder`) or an existing daemon works too. If you just want
to see the wrap → discover → invoke loop end-to-end today, the self-contained
two-node path is the SDK harness in
[Discover and Invoke](/docs/guides/discover-and-invoke); this page is the operator
command for federating a tool onto a mesh that already exists.

## Wrap a server

```
net-mesh wrap github \
  --node-addr 203.0.113.7:4433 --node-pubkey 0x<peer-hex> --psk-hex <psk> \
  --identity ./operator.toml \
  --env GITHUB_TOKEN=ghp_xxx \
  -- npx -y @modelcontextprotocol/server-github
```

- `github` is a short **label** for this wrapped server (shown in output; not a
  tool id).
- Everything after `--` is the **stdio MCP server command** to spawn.
- `--identity` is your operator identity file (`seed_hex = "..."`). Owner-only
  scoping keys on it, so use a stable identity, not an ephemeral key.
- `--env KEY=VALUE` (repeatable) sets environment for the child server. **These
  stay in the child process on this machine and never transit the mesh** — this is
  how credentials stay local. The one deliberate exception, for remote/HTTP
  destinations that only speak bearer auth, is opt-in, deny-by-default
  [credential forwarding](/docs/reference/mcp-bridge#credential-forwarding-opt-in-deny-by-default);
  a wrapped stdio server like this one never forwards.

`net-mesh wrap` is long-running. It emits a `wrapped` event (the served + skipped
tools, the announced visibility/scope, and any widened origins), then a
`tools_changed` event whenever the server's tool set changes, and a
`server_exited` event when it stops — at which point the capabilities are
withdrawn from the mesh.

## Owner-only by default

Every wrapped tool is announced as **visible to the mesh but invocable only by the
same root identity** — the owner. Discovery is not authorization: other nodes can
_see_ and _describe_ the capability, but a call from outside the owner scope is
rejected at the wrapper. The wrapper goes by the identity that the caller has
proven on its connection with a signature, not by what the call says about itself.
`net-mesh mcp serve` and the capability gateways prove it for you. Code that calls
a wrapped tool directly does so first, with `prove_identity_to(<provider>)`
(`proveIdentityTo` in Node), once per connection.

To widen who may invoke, admit specific caller origins explicitly:

```
net-mesh wrap github --allow 0x<caller-origin> --allow 0x<other-origin> \
  --node-addr <peer> --node-pubkey <hex> --psk-hex <psk> \
  -- npx -y @modelcontextprotocol/server-github
```

`--allow` widens the _local_ enforcement beyond the owner; the announced scope
label stays the owner identity, so consumers read the reported `allowed_origins`
to know who may actually invoke.

## Open a tool to strangers

On an open mesh, `--public` lets anyone call the tools:

```
net-mesh wrap weather --mesh street --public --no-credentials --force \
  -- python3 weather_server.py
```

**The server runs as you.** A stranger can ask it for anything that it can read or
do on this machine, your files included. Open only a server whose tools you would
let anyone use, and run it in a container or under another account if in doubt.

- **No credentials.** You have to say that the server holds none, with
  `--no-credentials --force`. It is refused all the same when a credential is in
  plain sight: an `--env` name or an option that looks like a secret, an address
  with a password in it, or a known client of an external service. This does not
  find a secret that the server reads from a file.
- **A minimal environment.** The server does not get the variables of your shell,
  only what programs need to start (`PATH`, `HOME` and the like). Pass what else it
  needs with `--env`.
- **Limits.** One caller gets 30 calls a minute and everybody together 300; change
  that with `--per-caller-limit` and `--total-limit`. At most 16 calls run at once, 2
  of one caller, for up to 60 seconds each. Anyone can make another identity, so the
  total is the limit that holds, and one person can use all of it up.

`--public` cannot be combined with `--allow` or `--owner-root`. To offer some tools
to everybody and others to a few, run `wrap` twice. If the server adds a tool while
it runs, that one is public too.

## Credential status

`net-mesh wrap` classifies each wrapped tool's credential exposure automatically. You
can override:

- `--credentialed` — force status to `credentialed` (upward; always allowed).
- `--no-credentials --force` — force status to `none` (downward; requires
  `--force` to confirm you really mean it).

Credential status flows into the descriptor a consumer sees, and into the consent
gate on the demand side ([Expose Net as MCP](/docs/guides/expose-net-as-mcp)):
anything credentialed is search/describe-only until a human approves it.

## Limits of the `mcp_bridge` tier

Wrapped tools carry `compat_tier: "mcp_bridge"` and are **request/response only —
no streams, no migration, no artifacts**. Use a native capability
([Discover and Invoke](/docs/guides/discover-and-invoke)) when the operation needs
Net streams, typed task state, artifact transfer, or migration.

## Embedding it (library)

The CLI is a thin frontend over the bridge library's public surface:
`net_mcp::wrap::ServerPublisher::publish_server` spawns and publishes the
server, returning a `PublicationHandle` you `refresh()` on tool changes and
`withdraw()` to reverse. A publisher is scoped to one `Mesh` and merges every
publication it makes into the node's single announcement, so one process can
publish several MCP servers (with distinct tool ids) and withdraw them
independently. The end-to-end path is demonstrated in
`adapters/mcp/tests/wrap_end_to_end.rs`.
