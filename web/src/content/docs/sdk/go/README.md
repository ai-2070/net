---
title: Go
description: "Use the Go binding with explicit errors, cgo linking, and cursor-based polling for event-bus consumption."
---

# Go SDK

The Go binding exposes the event bus, capability discovery, and nRPC through cgo.
Bus consumption is cursor-based: call `Poll` rather than iterating an async stream.
Every operation returns an `error` for the caller to handle.

```bash
go get github.com/ai-2070/net/go
```

The package identifier is `net`, so calls read `net.New(...)` and
`net.NewMeshNode(...)`. The required native shared library must also be available
to the compiler and at runtime; see the [Go install guide](/docs/start/install/go).

## Choose the entry point

- **`net.New`** creates the event bus and exposes `Ingest` and `Poll`.
- **`net.NewMeshNode`** creates the mesh node for capability announcements and
  discovery. `net.NewMeshRpc` supplies tools and RPC.

## Follow the capability path

1. [Quickstart](/docs/sdk/go/quickstart)
2. [Announce](/docs/sdk/go/announce)
3. [Discover](/docs/sdk/go/discover)
4. [Invoke](/docs/sdk/go/invoke)
5. [Watch](/docs/sdk/go/watch)
6. [Artifacts](/docs/sdk/go/artifacts)
7. [Errors](/docs/sdk/go/errors)

## Protected services

Organization auth ([concepts](/docs/concepts/organizations)) is at parity, all in
the one `libnet`: the provider registers with `net.ServeOrg[Req, Resp]` for unary or
`net.ServeOrgStreaming` / `net.ServeOrgClientStream` / `net.ServeOrgDuplex`, and the
caller binds with `net.NewOrgClient(node, creds)` and uses `client.CallBytes` beside
`client.CallStreaming` / `client.CallClientStream` / `client.CallDuplex`, or the
typed `net.OrgCall[Req, Resp]`. `client.Prepare(service)` readies its providers
ahead of the first call, which otherwise waits an extra round trip. The subnet
authority plane
([concepts](/docs/concepts/subnets)) adds
`net.ServeSubnetExported[Req, Resp](node, service, exportName, handler)` for a
provider inside a protected subnet (`exportName` resolves against
`MeshConfig.SubnetExports`), `net.CallExported[Req, Resp](ctx, client, service,
req)` on the org client, and the runtime admin verbs
(`InstallSubnetGatewayCredentials`, `DeclareSubnetBoundaries`,
`ApplySubnetControlFact`). Classify `subnet:<kind>` failures with
`errors.Is(err, net.ErrSubnet)` and `net.ParseSubnetKind`
([reference](/docs/reference/error-codes)).

Subnet **trust anchors** are construction-time state on `MeshConfig`:
`SubnetAuthorities`, `SubnetAttachment`, `SubnetControlChannel`, and
`SubnetExports`. Rust converts and validates them through the same frozen DTOs
every other SDK uses, before the node exists, so a standalone Go program can
stand up a subnet *gateway* on its own.

The [Artifacts](/docs/sdk/go/artifacts) page covers cross-peer blob and directory
transfer, trees with erasure coding, range reads and repair.
