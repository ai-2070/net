---
title: Join an Open Mesh
description: One command puts your machine on a mesh that anybody may join. Then provide a tool, use someone else's, or join from your own program.
---

# Join an open mesh

```sh
net-mesh up --mesh <DESCRIPTOR>#<ROOT_KEY>
```

That joins the mesh and runs a node on it. The same line runs it again later, so
it is also the line for a service file. There is no account, no invite and
nothing to confirm.

An **open mesh** is one that anybody may join. Whoever runs it publishes the two
halves of that argument: a **descriptor**, which lists the mesh's hubs, and the
**root key** that signed it. The descriptor can be a file, an `https://` address
or the `netmesh-open_` text itself. A descriptor that another key signed is
refused, so get the root key from somewhere you trust.

There is no Net-wide public mesh to join yet. Until there is, use the descriptor
of somebody who runs a mesh, or [start your own](#start-your-own).

## Install the command

```sh
cargo install net-cli        # or: npm i -g @net-mesh/cli
                             # or: pip install net-mesh-cli
```

All three install the same `net-mesh` binary.

## What joining means

- **You can reach everybody, and they can reach you.** A hub carries traffic
  between nodes that cannot connect directly. It is encrypted end to end, so the
  hub cannot read it.
- **Nobody may call your tools.** Joining gives others no rights on your machine.
- **You carry traffic for nobody but colleagues.** A node of an
  [organization](/docs/concepts/organizations) passes on traffic between two other
  members of it, when they cannot reach each other otherwise.
- **You are visible.** Everybody on the mesh can see what your node announces and
  the address it connects from. If the node belongs to an organization, they can
  see which one.
- **You get a new identity for this mesh.** It is kept on this machine and is not
  the one your other nodes use.

If others must not see your organization, run
[a private mesh beside it](/docs/reference/cli#a-private-mesh-beside-it).

## Use it

After the first time, the mesh's name is enough. Provide the tools of an MCP
server:

```sh
net-mesh wrap my-tools --mesh street -- <SERVER COMMAND>
```

Only you can call them until you [open them to
strangers](/docs/guides/wrap-mcp-server#open-a-tool-to-strangers). To use what
others provide, add this to your MCP client as a server:

```sh
net-mesh mcp serve --mesh street
```

See how your node is doing, or stop it:

```sh
net-mesh node status --mesh street
net-mesh node down --mesh street
```

## From your own program

One call does the same for a program. It shares what the command line joined, so
the name is enough there too.

```rust
let on = Mesh::join_open(OpenJoin::new("street", "my-app")).await?;
```

```typescript
const node = await MeshNode.joinOpen({ mesh: 'street', app: 'my-app' });
```

```python
node = NetMesh.join_open("street", "my-app")
```

```go
node, err := net.JoinOpenMesh(net.OpenJoin{Mesh: "street", App: "my-app"})
```

`my-app` names the program on the mesh. Its identity is kept under that name, so
it is the same node the next time. Two things to know:

- **Whatever the program serves, strangers can call.** Unlike `net-mesh wrap`, a
  plain service has no owner-only default.
- **Open a session before the first call to somebody.** After joining, the program
  is connected to a hub and to nobody else. `ensure_session(node)` connects it to
  the node you want, directly or through the hub.

## Start your own

This runs a whole open mesh on one machine. For a real one, use an address that
others can reach in place of `127.0.0.1:4433`.

```sh
# The root key. Whoever has this file decides what the mesh is: keep it offline.
net-mesh identity generate --out root.toml

# What others need to know about the hub. Prints the contact used below.
net-mesh mesh hub-contact --addr 127.0.0.1:4433 --state-dir ./hub

# The descriptor. Also prints the root key, as `root`.
net-mesh mesh descriptor sign --root-identity root.toml --name street \
  --hub '<CONTACT>' --out street.mesh

# The hub. It keeps running.
net-mesh up --mesh 'street.mesh#<ROOT_KEY>' --state-dir ./hub --bind 127.0.0.1:4433
```

Anybody with `street.mesh` and the root key can now join from another terminal:

```sh
net-mesh up --mesh 'street.mesh#<ROOT_KEY>'
```

It prints a `ready` line in which `open_mesh.attached` is `true`.

## Run a hub

Anybody may run a hub of an open mesh. Nobody has to approve it, and the
descriptor does not have to list it. On a machine that others can reach:

```sh
net-mesh up --mesh '<DESCRIPTOR>#<ROOT_KEY>' --hub hub.example.org:4433
```

The node carries traffic for everybody, announces itself, and connects to the
other hubs it hears of. Open that UDP port in your firewall. The `ready` line has
an `open_mesh.contact`, which others can use to choose your hub:

```sh
net-mesh up --mesh '<DESCRIPTOR>#<ROOT_KEY>' --via '<CONTACT>'
```

Members that did not choose it remember it all the same, and move to it when the
hubs of the descriptor are gone. So a mesh can outlive the people who started it.

**You do not have to trust a hub.** It cannot read what it carries, speak for
somebody else, or claim to be the way to a node that does not use it. It can see
who talks to whom among those it carries for, and it can drop their traffic.

**What a hub costs you.** It passes on whatever its members send, with no limit on
bandwidth. Strangers get 64 sessions from one address and 16,384 in all, so they
cannot fill its memory. A flood that fills the link itself is for your hosting
provider to stop.

## Next

- [Wrap an MCP server](/docs/guides/wrap-mcp-server)
- [`net-mesh mesh` reference](/docs/reference/cli#net-mesh-mesh)
- [Discover and invoke](/docs/guides/discover-and-invoke)
