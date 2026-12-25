// The first live nRPC registration through the Node binding.
//
// Every other `mesh_rpc` test in this directory drives a stub object
// that implements the `MeshRpc` shape in TypeScript. None had ever
// built a `MeshRpc` from a real `NetMesh` and registered a handler on
// it — and registration was the broken part.
//
// `MeshRpc.serve*` is a synchronous `#[napi]` method, so it runs on
// the JS thread, which is not a Tokio worker. `MeshNode::serve_rpc*`
// spawns its inbound-event bridge with a bare `tokio::spawn`, which
// panics "there is no reactor running" when nothing is entered.
// napi-rs turns that panic into a thrown JS error, so the first live
// `serve()` in any consumer's code threw and no test in the repo could
// see it. The binding now carries the handle captured in
// `NetMesh.create()` — which IS on the runtime, being async — and
// enters it around each registration.
//
// So these are registration witnesses first and call witnesses second.
// Two nodes over real loopback UDP in one process: enough for
// registration, dispatch and teardown, but NOT the two-OS-process
// witness the decision asks for. That one belongs in CI against a
// packaged artifact.

import { afterEach, describe, expect, it } from 'vitest'

import { appError, RetryPolicy, TypedMeshRpc } from '../mesh_rpc'
import { classifyError, handlerRan, RpcServerError } from '../errors'

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const binding: any = await import('../index')
const { NetMesh, MeshRpc } = binding

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Mesh = any
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Rpc = any

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

// Each case gets its own PSK, so it gets its own mesh. It costs
// nothing and keeps a failure in one case from surfacing as a hang in
// another, which is how the terminal-frame defect first presented.
let pskCounter = 0
const nextPsk = () => (pskCounter += 1).toString(16).padStart(2, '0').repeat(32)

const meshes: Mesh[] = []
const rpcs: Rpc[] = []

async function node(psk: string): Promise<Mesh> {
  const mesh = await NetMesh.create({ bindAddr: '127.0.0.1:0', psk })
  meshes.push(mesh)
  return mesh
}

/** A connected, started server/client pair plus their `MeshRpc`s. */
async function pair(): Promise<{
  server: Mesh
  client: Mesh
  serverRpc: Rpc
  clientRpc: Rpc
}> {
  const psk = nextPsk()
  const server = await node(psk)
  const client = await node(psk)

  // The a2a handshake: the acceptor waits for the connector's routed
  // handshake while the connector dials — both before `start()`.
  const accepted = server.accept(client.nodeId())
  await sleep(50)
  await client.connect(server.localAddr(), server.publicKey(), server.nodeId())
  await accepted

  server.start()
  client.start()

  // Exchange signed capability announcements so each side TOFU-pins
  // the other's entity id. The duplex serve bridge is flow-controlled
  // and its upload-grant classifier treats an unpinned caller as
  // untrusted, dropping the REQUEST before the fold — the same
  // footing `tests/integration_nrpc_duplex.rs` establishes.
  await Promise.all([
    server.announceCapabilities({}),
    client.announceCapabilities({}),
  ])
  await sleep(300)

  const serverRpc = MeshRpc.fromMesh(server)
  const clientRpc = MeshRpc.fromMesh(client)
  rpcs.push(serverRpc, clientRpc)

  return { server, client, serverRpc, clientRpc }
}

afterEach(async () => {
  // Every `MeshRpc` must be closed before its mesh can shut down: the
  // envelope holds an `Arc<MeshNode>` and `shutdown()` needs sole
  // ownership.
  rpcs.splice(0).forEach((rpc) => rpc.close())
  await Promise.all(meshes.splice(0).map((m) => m.shutdown()))
})

describe('live nRPC registration through the Node binding', () => {
  it('registers a unary handler and dispatches a real call to it', async () => {
    const { server, serverRpc, clientRpc } = await pair()

    // This line is the witness. Before the fix it threw
    // "there is no reactor running".
    const handle = serverRpc.serve('live.unary', async (req: Buffer) =>
      Buffer.concat([Buffer.from('echo:'), req]),
    )
    expect(handle.isClosed()).toBe(false)

    const resp = await clientRpc.call(
      server.nodeId(),
      'live.unary',
      Buffer.from('hello'),
    )
    expect(resp.toString()).toBe('echo:hello')

    handle.close()
    expect(handle.isClosed()).toBe(true)
  }, 30_000)

  // A reply over the 1 MiB limit is replaced by an error after its handler
  // ran. A handler that fails has the same status and no such mark.
  it('does not run a handler again when only its reply was lost', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const runs = { lost: 0, failing: 0 }
    const lost = serverRpc.serve('live.lost', async () => {
      runs.lost += 1
      return Buffer.alloc(2 * 1024 * 1024)
    })
    const failing = serverRpc.serve('live.failing', async () => {
      runs.failing += 1
      throw new Error('boom')
    })
    const typed = new TypedMeshRpc(clientRpc)
    const failure = async (service: string, policy: RetryPolicy) => {
      try {
        await typed.callWithRetry(server.nodeId(), service, {}, undefined, policy)
      } catch (e) {
        return e
      }
      throw new Error('the call succeeded')
    }
    const fast = { maxAttempts: 3, initialBackoffMs: 1 }

    const err = await failure('live.lost', new RetryPolicy(fast))
    expect(runs.lost).toBe(1)
    expect(handlerRan(err)).toBe(true)
    const seen = classifyError(err) as RpcServerError
    expect(seen).toBeInstanceOf(RpcServerError)
    expect([seen.status, seen.handlerRan]).toEqual([6, true])

    const plain = await failure('live.failing', new RetryPolicy(fast))
    expect(runs.failing).toBe(3)
    expect(handlerRan(plain)).toBe(false)
    expect((classifyError(plain) as RpcServerError).status).toBe(6)

    // The caller's own predicate has the final say.
    await failure('live.lost', new RetryPolicy({ ...fast, retryable: () => true }))
    expect(runs.lost).toBe(4)
    lost.close()
    failing.close()
  }, 60_000)

  it('registers a server-streaming handler and delivers every chunk', async () => {
    const { server, serverRpc, clientRpc } = await pair()

    const handle = serverRpc.serveStreaming(
      'live.streaming',
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      async ([req, sink]: [Buffer, any]) => {
        for (let i = 0; i < 3; i += 1) {
          sink.send(Buffer.from(`${req.toString()}-${i}`))
        }
        return Buffer.alloc(0)
      },
    )

    const stream = await clientRpc.callStreaming(
      server.nodeId(),
      'live.streaming',
      Buffer.from('chunk'),
    )
    const got: string[] = []
    for (let c = await stream.next(); c !== null; c = await stream.next()) {
      got.push(c.toString())
    }
    expect(got).toEqual(['chunk-0', 'chunk-1', 'chunk-2'])

    stream.close()
    handle.close()
  }, 30_000)

  it('registers a client-streaming handler and folds every chunk', async () => {
    const { server, serverRpc, clientRpc } = await pair()

    const handle = serverRpc.serveClientStream(
      'live.clientstream',
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      async (stream: any) => {
        const parts: string[] = []
        for (let c = await stream.next(); c !== null; c = await stream.next()) {
          parts.push(c.toString())
        }
        return Buffer.from(parts.join('+'))
      },
    )

    const call = await clientRpc.callClientStream(
      server.nodeId(),
      'live.clientstream',
    )
    await call.send(Buffer.from('a'))
    await call.send(Buffer.from('b'))
    await call.send(Buffer.from('c'))
    expect((await call.finish()).toString()).toBe('a+b+c')

    handle.close()
  }, 30_000)

  it('registers a duplex handler and echoes in both directions', async () => {
    const { server, serverRpc, clientRpc } = await pair()

    const handle = serverRpc.serveDuplex(
      'live.duplex',
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      async ([stream, sink]: [any, any]) => {
        for (let c = await stream.next(); c !== null; c = await stream.next()) {
          sink.send(Buffer.concat([Buffer.from('re:'), c]))
        }
        return Buffer.alloc(0)
      },
    )

    const call = await clientRpc.callDuplex(server.nodeId(), 'live.duplex')
    await call.send(Buffer.from('one'))
    await call.send(Buffer.from('two'))
    await call.finishSending()

    const got: string[] = []
    for (let c = await call.next(); c !== null; c = await call.next()) {
      got.push(c.toString())
    }
    expect(got).toEqual(['re:one', 're:two'])

    await call.close()
    handle.close()
  }, 30_000)

  it('all four shapes register on one MeshRpc', async () => {
    const { serverRpc } = await pair()

    // A service offering every call shape registers each on its own
    // name — the arrangement that would have thrown four times over.
    const handles = [
      serverRpc.serve('live.all.unary', async () => Buffer.alloc(0)),
      serverRpc.serveStreaming('live.all.ss', async () => Buffer.alloc(0)),
      serverRpc.serveClientStream('live.all.cs', async () => Buffer.alloc(0)),
      serverRpc.serveDuplex('live.all.dx', async () => Buffer.alloc(0)),
    ]
    expect(handles.map((h) => h.isClosed())).toEqual([false, false, false, false])
    handles.forEach((h) => h.close())
    expect(handles.map((h) => h.isClosed())).toEqual([true, true, true, true])
  }, 30_000)

  it('closing the serve handle stops new dispatch', async () => {
    const { server, serverRpc, clientRpc } = await pair()

    const handle = serverRpc.serve('live.closed', async () =>
      Buffer.from('served'),
    )
    expect(
      (
        await clientRpc.call(server.nodeId(), 'live.closed', Buffer.alloc(0))
      ).toString(),
    ).toBe('served')

    handle.close()

    // The registration is gone; the call must not reach a handler.
    // Which error surfaces is a substrate concern — that it fails at
    // all is the property under test.
    await expect(
      clientRpc.call(server.nodeId(), 'live.closed', Buffer.alloc(0), {
        deadlineMs: 2_000,
      }),
    ).rejects.toThrow()
  }, 30_000)

  it('the observer hook installs from the same synchronous surface', async () => {
    const { serverRpc } = await pair()

    // `setObserver` spawns a drain task and reached for
    // `Handle::current()` from a sync `#[napi]` method — the same
    // defect as the serve seams, one method over.
    expect(() => serverRpc.setObserver(() => {})).not.toThrow()
    expect(() => serverRpc.setObserver(null)).not.toThrow()
  }, 30_000)

  // NCALL-03: the RAW native observer dispatch contains a failing
  // observer. Pre-fix a plain TSFN `call` left the throw pending and
  // napi-rs escalated it through `napi_fatal_exception` — an
  // `uncaughtException` (which vitest reports as an unhandled error and
  // which ends a default Node process) — and an `async` observer's
  // rejection became an unhandled rejection.
  it('a throwing or rejecting raw observer cannot escape the native dispatch', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serve('live.observed', async (req: Buffer) => req)

    const escaped: unknown[] = []
    const onEscape = (e: unknown) => escaped.push(e)
    process.on('uncaughtException', onEscape)
    process.on('unhandledRejection', onEscape)
    try {
      let syncCalls = 0
      clientRpc.setObserver(() => {
        syncCalls += 1
        throw new Error('raw observer boom')
      })
      await clientRpc.call(server.nodeId(), 'live.observed', Buffer.from('a'))
      for (let i = 0; i < 50 && syncCalls === 0; i++) await sleep(20)
      expect(syncCalls).toBeGreaterThan(0)

      let asyncCalls = 0
      clientRpc.setObserver(async () => {
        asyncCalls += 1
        throw new Error('raw async observer boom')
      })
      await clientRpc.call(server.nodeId(), 'live.observed', Buffer.from('b'))
      for (let i = 0; i < 50 && asyncCalls === 0; i++) await sleep(20)
      expect(asyncCalls).toBeGreaterThan(0)
      // Let unhandled-rejection detection run.
      await sleep(50)

      expect(escaped).toEqual([])
      // And the RPC surface still works after both.
      const resp = await clientRpc.call(
        server.nodeId(),
        'live.observed',
        Buffer.from('after'),
      )
      expect(resp.toString()).toBe('after')
    } finally {
      clientRpc.setObserver(null)
      process.off('uncaughtException', onEscape)
      process.off('unhandledRejection', onEscape)
      handle.close()
    }
  }, 30_000)

  it('close releases the node so the mesh can shut down', async () => {
    const { server, client, serverRpc, clientRpc } = await pair()

    // The envelope holds an `Arc<MeshNode>`; `shutdown()` needs sole
    // ownership. Before `close()` existed there was no way to give it
    // up, and this rejected until V8 finalized the class.
    await expect(server.shutdown()).rejects.toThrow(/outstanding references/)

    expect(serverRpc.isClosed).toBe(false)
    serverRpc.close()
    expect(serverRpc.isClosed).toBe(true)
    serverRpc.close() // idempotent

    await expect(server.shutdown()).resolves.toBeUndefined()

    clientRpc.close()
    await client.shutdown()
    // Already drained; keep afterEach from double-shutting them.
    meshes.length = 0
    rpcs.length = 0
  }, 30_000)

  it('a closed MeshRpc refuses work instead of using a stale node', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serve('live.after.close', async () =>
      Buffer.from('ok'),
    )

    clientRpc.close()

    expect(() => clientRpc.reserveCancelToken()).toThrow(/nrpc:closed/)
    expect(() => clientRpc.findServiceNodes('live.after.close')).toThrow(
      /nrpc:closed/,
    )
    expect(() => clientRpc.metricsSnapshot()).toThrow(/nrpc:closed/)
    await expect(
      clientRpc.call(server.nodeId(), 'live.after.close', Buffer.alloc(0)),
    ).rejects.toThrow(/nrpc:closed/)

    // A handle issued before the close still owns its registration —
    // it holds the serve handle, not this envelope.
    expect(handle.isClosed()).toBe(false)
    handle.close()
  }, 30_000)
})

// NODE-3 breadth (§23 audit): the three PUBLIC serve bridges release the
// handles they gave the handler at the supervisor's forced drop — promptly,
// never V8-GC-quantized. On the public surface a caller CANCEL only flips
// the handler's cancellation token (there is no retire arm); the forced
// drop is the call's DEADLINE, which the request carries to the provider.
// The org twins (caller-CANCEL retirement) live in `org_live.test.ts`.
describe('forced drop releases handler handles on every public serve bridge', () => {
  // Short enough that the release lands well inside the 10 s poll.
  const DROP_DEADLINE_MS = 1_500

  async function waitFor(cond: () => boolean, what: string): Promise<void> {
    const deadline = Date.now() + 10_000
    while (Date.now() < deadline && !cond()) await sleep(25)
    expect(cond(), what).toBe(true)
  }

  async function sinkReleased(sink: { send: (b: Buffer) => boolean }): Promise<boolean> {
    const deadline = Date.now() + 10_000
    while (Date.now() < deadline) {
      if (!sink.send(Buffer.from('late'))) return true
      await sleep(50)
    }
    return false
  }

  async function streamReleased(stream: { next: () => Promise<Buffer | null> }): Promise<boolean> {
    const deadline = Date.now() + 10_000
    while (Date.now() < deadline) {
      const outcome = await Promise.race([
        stream.next().then(
          () => 'pulled' as const,
          (e: unknown) =>
            String((e as Error).message).includes('stream_closed') ? 'refused' : 'other',
        ),
        sleep(250).then(() => 'parked' as const),
      ])
      if (outcome === 'refused') return true
      if (outcome === 'other') return false
      await sleep(50)
    }
    return false
  }

  it('server_streaming_forced_drop_releases_the_sink', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    let hSink: { send: (b: Buffer) => boolean } | undefined
    const handle = serverRpc.serveStreaming(
      'live.drop.ss',
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      ([, sink]: [Buffer, any]) => {
        hSink = sink
        return sleep(30_000).then(() => Buffer.alloc(0))
      },
    )
    const stream = await clientRpc.callStreaming(server.nodeId(), 'live.drop.ss', Buffer.from('x'), {
      deadlineMs: DROP_DEADLINE_MS,
    })
    await waitFor(() => hSink !== undefined, 'the handler ran and captured its sink')
    expect(await sinkReleased(hSink as NonNullable<typeof hSink>), 'sink released promptly').toBe(
      true,
    )
    await stream.close()
    handle.close()
  }, 60_000)

  // A CONTRACT pin, not a guard discriminator: with the guard's release
  // disabled this still passes — the fold's own input close refuses the
  // pull once the handler is force-dropped, and JS cannot observe the
  // request stream's Arc directly. The sink-side witnesses discriminate
  // (red with the release disabled).
  it('client_streaming_forced_drop_releases_the_request_stream', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    let hStream: { next: () => Promise<Buffer | null> } | undefined
    const handle = serverRpc.serveClientStream(
      'live.drop.cs',
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      (stream: any) => {
        hStream = stream
        return sleep(30_000).then(() => Buffer.alloc(0))
      },
    )
    const call = await clientRpc.callClientStream(server.nodeId(), 'live.drop.cs', {
      deadlineMs: DROP_DEADLINE_MS,
    })
    await call.send(Buffer.from('a'))
    await waitFor(() => hStream !== undefined, 'the handler ran and captured its request stream')
    expect(
      await streamReleased(hStream as NonNullable<typeof hStream>),
      'request stream released promptly',
    ).toBe(true)
    await call.close()
    handle.close()
  }, 60_000)

  it('duplex_forced_drop_releases_both_handles', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    let hStream: { next: () => Promise<Buffer | null> } | undefined
    let hSink: { send: (b: Buffer) => boolean } | undefined
    const handle = serverRpc.serveDuplex(
      'live.drop.dx',
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      ([stream, sink]: [any, any]) => {
        hStream = stream
        hSink = sink
        return sleep(30_000).then(() => Buffer.alloc(0))
      },
    )
    const call = await clientRpc.callDuplex(server.nodeId(), 'live.drop.dx', {
      deadlineMs: DROP_DEADLINE_MS,
    })
    await call.send(Buffer.from('a'))
    await waitFor(() => hSink !== undefined, 'the handler ran and captured its handles')
    expect(await sinkReleased(hSink as NonNullable<typeof hSink>), 'sink released promptly').toBe(
      true,
    )
    expect(
      await streamReleased(hStream as NonNullable<typeof hStream>),
      'request stream released promptly',
    ).toBe(true)
    await call.close()
    handle.close()
  }, 60_000)
})

// SDK audit 2026-10-11: `handlerTimeoutMs` bounded only the TSFN dispatch,
// and an `async` handler returns its Promise at once — so a handler whose
// promise never settled held its task and in-flight slot forever.
// NCALL-02: a raw handler that throws `appError` BEFORE returning its
// Promise (synchronous validation) must surface the same Application
// status as one that rejects. Only unary classified the synchronous
// throw; the three streaming bridges sent it to the caller as Internal
// (0x0006), discarding the status the raw API documents.
describe('a synchronous appError throw keeps its status on every serve shape', () => {
  const rejected = /status=0x8002/

  // Deliberately NOT `async`: an async function never throws
  // synchronously, it rejects, and that path was already classified.
  const refuse = (): never => {
    throw appError(0x8002, 'rejected')
  }

  it('unary', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serve('live.sync.unary', refuse)
    await expect(
      clientRpc.call(server.nodeId(), 'live.sync.unary', Buffer.from('x')),
    ).rejects.toThrow(rejected)
    handle.close()
  }, 30_000)

  it('server streaming', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serveStreaming('live.sync.streaming', refuse)
    const stream = await clientRpc.callStreaming(
      server.nodeId(),
      'live.sync.streaming',
      Buffer.from('x'),
    )
    await expect(stream.next()).rejects.toThrow(rejected)
    stream.close()
    handle.close()
  }, 30_000)

  it('client streaming', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serveClientStream('live.sync.clientstream', refuse)
    const call = await clientRpc.callClientStream(
      server.nodeId(),
      'live.sync.clientstream',
    )
    await expect(call.finish()).rejects.toThrow(rejected)
    handle.close()
  }, 30_000)

  it('duplex', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serveDuplex('live.sync.duplex', refuse)
    const call = await clientRpc.callDuplex(server.nodeId(), 'live.sync.duplex')
    await call.finishSending()
    await expect(call.next()).rejects.toThrow(rejected)
    await call.close()
    handle.close()
  }, 30_000)
})

describe('unary handler timeout bounds the promise, not just the dispatch', () => {
  it('cuts off a never-settling async handler at handlerTimeoutMs', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serve(
      'live.never',
      async () => new Promise<Buffer>(() => {}),
      300,
    )
    const started = Date.now()
    await expect(
      clientRpc.call(server.nodeId(), 'live.never', Buffer.from('x'), { deadlineMs: 10_000 }),
      // The handler timeout's own message, not just any failure (cubic
      // review of PR #1228: a bare toThrow() passed on unrelated errors).
    ).rejects.toThrow(/did not settle within 300 ms/)
    expect(Date.now() - started).toBeLessThan(5_000)
    handle.close()
  }, 30_000)
})

// cubic review of PR #1228: `handlerTimeoutMs: 0` ("no cap") was a
// ~584-million-year duration, and `Instant::now() + timeout` overflowed —
// the first invocation panicked inside the native handler bridge.
describe('handlerTimeoutMs: 0 disables the cap without overflowing', () => {
  it('serves a call with no handler timeout', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serve('live.nocap', async (req: Buffer) => req, 0)
    const reply = await clientRpc.call(server.nodeId(), 'live.nocap', Buffer.from('ok'), {
      deadlineMs: 10_000,
    })
    expect(Buffer.from(reply).toString()).toBe('ok')
    handle.close()
  }, 30_000)
})

// Streamed calls must not lose chunks silently
// (APP_INTEGRATION_BLOCKERS_PLAN.md Phase 3). `sendWait` waits for room
// instead of dropping, so a handler that produces as fast as it can
// still delivers every chunk, in order, to a flow-controlled caller.
//
// A chunk must fit one packet (8104 bytes with its envelope); a larger
// one ends the call with an explicit `server_error`, not a silent drop.
// 7 KB is the largest round size under that.
// NCALL-01 residual: an `async fn` binding runs its whole body on a
// tokio worker after the Promise is returned, so a request Buffer it
// copied there could already have been rewritten by the caller. The
// copy now happens as napi converts the argument, on the JS thread.
// Rewriting the Buffer the moment `call()` returns must not change what
// the server receives. The old race depended on worker wake-up timing,
// so this repeats the call; with the fix no iteration can differ.
describe('a request Buffer is snapshotted when the call is made', () => {
  it('rewriting it after call() returns does not change the request', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    const handle = serverRpc.serve('live.snapshot', async (req: Buffer) => req)
    const buf = Buffer.alloc(4096)
    for (let i = 0; i < 50; i += 1) {
      buf.fill(i)
      const sent = Buffer.from(buf)
      const pending = clientRpc.call(server.nodeId(), 'live.snapshot', buf)
      buf.fill(0xff)
      const echoed: Buffer = await pending
      expect(echoed.equals(sent), `iteration ${i}`).toBe(true)
    }
    handle.close()
  }, 60_000)
})

describe('streamed-call backpressure', () => {
  for (const kb of [1, 7]) {
    it(`sendWait delivers every ${kb} KB chunk in order`, async () => {
      const { server, serverRpc, clientRpc } = await pair()
      const n = kb === 1 ? 4000 : 2000
      const handle = serverRpc.serveStreaming(
        `live.backpressure.${kb}`,
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        async ([, sink]: [Buffer, any]) => {
          for (let i = 0; i < n; i += 1) {
            const chunk = Buffer.alloc(kb * 1024)
            chunk.writeUInt32BE(i, 0)
            expect(await sink.sendWait(chunk)).toBe(true)
          }
          return Buffer.alloc(0)
        },
      )
      const stream = await clientRpc.callStreaming(
        server.nodeId(),
        `live.backpressure.${kb}`,
        Buffer.from('go'),
        { streamWindowInitial: 64 },
      )
      let got = 0
      for (let c = await stream.next(); c !== null; c = await stream.next()) {
        expect(c.readUInt32BE(0)).toBe(got)
        got += 1
      }
      expect(got).toBe(n)
      stream.close()
      handle.close()
    }, 60_000)
  }

  it('send reports a dropped chunk as false', async () => {
    const { server, serverRpc, clientRpc } = await pair()
    let refused = 0
    const handle = serverRpc.serveStreaming(
      'live.backpressure.drop',
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      async ([, sink]: [Buffer, any]) => {
        // A burst well past the 1024-chunk queue with the caller granting
        // only 8: some sends must be refused, and say so.
        for (let i = 0; i < 4096; i += 1) {
          if (!sink.send(Buffer.alloc(16))) refused += 1
        }
        return Buffer.alloc(0)
      },
    )
    const stream = await clientRpc.callStreaming(
      server.nodeId(),
      'live.backpressure.drop',
      Buffer.from('go'),
      { streamWindowInitial: 8 },
    )
    let got = 0
    for (let c = await stream.next(); c !== null; c = await stream.next()) got += 1
    expect(refused).toBeGreaterThan(0)
    expect(got).toBeLessThanOrEqual(4096 - refused)
    stream.close()
    handle.close()
  }, 60_000)

  // NCALL-01: `send` returns true / `sendWait` resolves true once a chunk
  // is ADMITTED to the per-call queue, and with a one-chunk window it then
  // waits for credit. A handler that reuses one Buffer after admission must
  // still deliver what it submitted: the binding snapshots the bytes at the
  // call, it does not alias the Buffer (which put the LAST write on the wire
  // for every chunk still queued).
  for (const mode of ['send', 'sendWait'] as const) {
    it(`${mode} delivers the submitted bytes of a reused Buffer`, async () => {
      const { server, serverRpc, clientRpc } = await pair()
      const n = 32
      const handle = serverRpc.serveStreaming(
        `live.reuse.${mode.toLowerCase()}`,
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        async ([, sink]: [Buffer, any]) => {
          const reused = Buffer.alloc(64)
          for (let i = 0; i < n; i += 1) {
            reused.fill(i)
            const admitted = mode === 'send' ? sink.send(reused) : await sink.sendWait(reused)
            expect(admitted).toBe(true)
          }
          // Overwrite once more after the last admission.
          reused.fill(0xff)
          return Buffer.alloc(0)
        },
      )
      const stream = await clientRpc.callStreaming(
        server.nodeId(),
        `live.reuse.${mode.toLowerCase()}`,
        Buffer.from('go'),
        { streamWindowInitial: 1 },
      )
      const got: number[] = []
      for (let c = await stream.next(); c !== null; c = await stream.next()) {
        expect(c.length).toBe(64)
        expect(c.every((b: number) => b === c[0])).toBe(true)
        got.push(c[0])
      }
      expect(got).toEqual(Array.from({ length: n }, (_, i) => i))
      stream.close()
      handle.close()
    }, 60_000)
  }
})
