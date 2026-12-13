---
title: Build a Recoverable Capability
description: "Stand up a capability behind a standby group, kill the primary mid-run, and prove the call fails over."
---

# Brief: Build a Recoverable Capability

**Goal.** Serve a native capability from two providers, invoke it by service name,
remove the first provider between calls, and verify that a later call selects the
standby. See [Submitted Is Not Completed](/docs/guides/submitted-is-not-completed)
for the distinction between a returned call and a verified workflow outcome.

## Prerequisites

- Install the SDK for your language ([Install](/docs/start/install) has the details):
  - Rust: `cargo add net-mesh-sdk tokio serde --features tokio/full,serde/derive`.
  - TypeScript: `npm install @net-mesh/core @net-mesh/sdk`.
  - Python: `pip install net-mesh net-mesh-sdk`.
  - Go: `go get github.com/ai-2070/net/go`, with cgo on and the `libnet` shared
    library built.
- No external mesh needed. This brief stands up its own three in-process nodes (a
  caller and two providers) connected to each other. The same failover, driven
  through the MCP gateway, is exercised in `adapters/mcp/tests/serve_end_to_end.rs`
  (`invoke_fails_over_when_the_primary_provider_goes_down`).

## Steps

1. **Serve the capability from two providers.** Register the same typed handler on
   both provider nodes under one service name, then announce, so the caller's
   capability index lists both. Serving alone does not announce. Every node that
   serves the name is a candidate for a service-name call, so the two handlers must
   be interchangeable. Tag each handler's output with its provider name:

   ```rust
   use net_sdk::capabilities::CapabilitySet;
   use net_sdk::mesh_rpc::Codec;

   let h1 = primary.serve_rpc_typed("summarize", Codec::Json, handler("primary"))?;
   let h2 = standby.serve_rpc_typed("summarize", Codec::Json, handler("standby"))?;
   primary.announce_capabilities(CapabilitySet::new()).await?;
   standby.announce_capabilities(CapabilitySet::new()).await?;
   ```

   ```typescript
   const primaryRpc = primary.rpc();
   const standbyRpc = standby.rpc();
   const h1 = primaryRpc.serve<SummarizeReq, SummarizeResp>(
     'summarize',
     handler('primary'),
   );
   const h2 = standbyRpc.serve<SummarizeReq, SummarizeResp>(
     'summarize',
     handler('standby'),
   );
   await primary.announceCapabilities({ tags: [] });
   await standby.announceCapabilities({ tags: [] });
   ```

   ```python
   h1 = primary.rpc().serve("summarize", handler("primary"))
   h2 = standby.rpc().serve("summarize", handler("standby"))
   primary.announce_capabilities({"tags": []})
   standby.announce_capabilities({"tags": []})
   ```

   ```go
   // Repeat on the standby with handler("standby").
   primaryRaw, err := net.NewMeshRpc(primary)
   if err != nil {
       return err
   }
   h1, err := net.TypedServe[SummarizeReq, SummarizeResp](
       net.NewTypedMeshRpc(primaryRaw), "summarize", handler("primary"),
   )
   if err != nil {
       return err
   }
   err = primary.AnnounceCapabilities(net.CapabilitySet{})
   ```

2. **Invoke by service name, not node id.** This is what makes failover possible.
   The caller picks one announced provider per call (round-robin by default), so
   the first call may land on either provider; the tag tells you which:

   ```rust
   use net_sdk::mesh_rpc::CallOptionsTyped;

   let resp: SummarizeResp = caller
       .call_service_typed("summarize", &req, CallOptionsTyped::default())
       .await?;
   ```

   ```typescript
   const rpc = caller.rpc();
   const resp = await rpc.callService<SummarizeReq, SummarizeResp>('summarize', req);
   ```

   ```python
   rpc = caller.rpc()
   resp = rpc.call_service("summarize", req)
   ```

   ```go
   callerRaw, err := net.NewMeshRpc(caller)
   if err != nil {
       return err
   }
   rpc := net.NewTypedMeshRpc(callerRaw)
   resp, err := net.TypedCallService[SummarizeReq, SummarizeResp](
       ctx, rpc, "summarize", req,
   )
   ```

3. **Kill the provider that answered** between two calls. Read the tag on the step 2
   response first: killing the other one leaves the answering provider up, and the
   post-kill call can land on it again and fail the tag check below. The snippets
   show the branch where the primary answered; if the standby did, close `h2` and
   shut down `standby` instead:

   ```rust
   drop(h1); // dropping the serve handle unregisters the service
   primary.shutdown().await?;
   ```

   ```typescript
   h1.close();
   primaryRpc.raw.close(); // shutdown fails while an RPC handle holds the node
   await primary.shutdown();
   ```

   ```python
   h1.close()
   primary.shutdown()
   ```

   ```go
   h1.Close()
   primaryRaw.Close()
   err = primary.Shutdown()
   ```

   Then invoke again by service name. In Rust, wrap the call in the retry helper so
   a transient failure during cutover is absorbed; each attempt re-resolves the
   provider:

   ```rust
   use net_sdk::mesh_rpc::CallOptionsTyped;
   use net_sdk::mesh_rpc_resilience::RetryPolicy;

   let resp: SummarizeResp = caller
       .call_service_typed_with_retry(
           "summarize",
           &req,
           CallOptionsTyped::default(),
           &RetryPolicy::default(),
       )
       .await?;
   ```

   TypeScript and Python have no service-name retry helper: their `callWithRetry`
   and `call_with_retry` take a pinned node id, which cannot fail over. Go has no
   retry helper at all. In those three, repeat the step 2 call and wrap it in your
   own loop that retries only transient errors.

## Expected output

- The first service-name call returns a result tagged with one provider.
- After that provider is shut down, the post-kill call returns a result from the
  other one: one successful response, no caller-visible error.

## Verify (acceptance)

- [ ] The pre-kill call and the post-kill call both return a valid `SummarizeResp`.
- [ ] The post-kill result demonstrably came from the surviving provider (the tag
      differs from the pre-kill one).
- [ ] Calling by a **pinned node id** instead of the service name (`call_typed` in
      Rust, `rpc.call` in TypeScript and Python, `net.TypedCall` in Go) does _not_
      select another provider. Provider reselection applies to service-name
      discovery.

## Pitfalls

- **Call by service name for failover.** A call pinned to a dead node id cannot
  reroute — it just fails.
- **Retry only retryable errors.** `RetryPolicy` re-issues transient/backpressure
  failures, not application errors — retrying a `bad request` forever is not
  recovery.
- For latency-sensitive paths, prefer **hedging** over retry: race a second
  provider instead of waiting for the first to fail. Rust hedges across the
  service's announced providers (`call_service_typed_with_hedge`); TypeScript and
  Python hedge across a node-id list you supply (`callWithHedgeTo`,
  `call_with_hedge_to`). Go has no hedge helper.
- A `CircuitBreaker` around a repeatedly-failing target stops you from burning every
  deadline on a provider that's already down. Rust, TypeScript and Python have one;
  Go does not.

See [Recover a Failed Workflow](/docs/guides/recover-failed-workflow) and the
per-SDK errors pages ([Rust](/docs/sdk/rust/errors),
[TypeScript](/docs/sdk/typescript/errors), [Python](/docs/sdk/python/errors),
[Go](/docs/sdk/go/errors)).
