// Optional validation of nRPC bodies against a described service, through
// the Node binding (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 8).
//
// The checks themselves are the Rust core's: this binding carries no
// validator of its own. These tests drive them over two real nodes: a
// provider checking requests and its own replies, a caller checking its
// own requests and the replies it gets, and the same for a stream's items.

import { afterEach, describe, expect, it } from 'vitest'

import { classifyError, RpcCodecError, RpcServerError } from '../errors'
import {
  compileServiceValidator,
  HedgePolicy,
  RetryPolicy,
  schemaViolation,
  TypedMeshRpc,
  type AnnouncedService,
  type ServiceValidator,
} from '../mesh_rpc'

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const binding: any = await import('../index')
const { NetMesh, MeshRpc } = binding

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Mesh = any

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

const REQUEST = JSON.stringify({
  type: 'object',
  properties: { text: { type: 'string' } },
  required: ['text'],
  additionalProperties: false,
})
const REPLY = JSON.stringify({
  type: 'object',
  properties: { summary: { type: 'string' } },
  required: ['summary'],
})
const TICK = JSON.stringify({
  type: 'object',
  properties: { seq: { type: 'integer' } },
  required: ['seq'],
})

let pskCounter = 0
const nextPsk = () =>
  (0xe0 + (pskCounter += 1)).toString(16).padStart(2, '0').repeat(32)

const meshes: Mesh[] = []
const rpcs: TypedMeshRpc[] = []

async function pair(): Promise<{
  provider: Mesh
  providerRpc: TypedMeshRpc
  peerRpc: TypedMeshRpc
}> {
  const psk = nextPsk()
  const provider = await NetMesh.create({ bindAddr: '127.0.0.1:0', psk })
  const peer = await NetMesh.create({ bindAddr: '127.0.0.1:0', psk })
  meshes.push(provider, peer)

  const accepted = provider.accept(peer.nodeId())
  await sleep(50)
  await peer.connect(provider.localAddr(), provider.publicKey(), provider.nodeId())
  await accepted
  provider.start()
  peer.start()

  const providerRpc = new TypedMeshRpc(MeshRpc.fromMesh(provider))
  const peerRpc = new TypedMeshRpc(MeshRpc.fromMesh(peer))
  rpcs.push(providerRpc, peerRpc)
  return { provider, providerRpc, peerRpc }
}

async function eventually<T>(
  read: () => T | null,
  want: (found: T) => boolean,
): Promise<T> {
  for (let i = 0; i < 400; i += 1) {
    const found = read()
    if (found !== null && want(found)) return found
    await sleep(25)
  }
  throw new Error(`never held; last read ${JSON.stringify(read())}`)
}

/** The error `op` rejects with. */
async function failure(op: () => Promise<unknown>): Promise<unknown> {
  try {
    await op()
  } catch (e) {
    return e
  }
  throw new Error('expected the call to fail')
}

type Req = { text: unknown; mode?: string }
type Resp = { summary?: string; digest?: string }

/** Echoes `text` as `summary`; the text `break` returns a reply its own
 * schema rejects. */
const summarize =
  (runs: { count: number }) =>
  async (req: Req): Promise<Resp> => {
    runs.count += 1
    return req.text === 'break' ? { digest: 'not declared' } : { summary: String(req.text) }
  }

afterEach(async () => {
  rpcs.splice(0).forEach((rpc) => rpc.raw.close())
  await Promise.all(meshes.splice(0).map((m) => m.shutdown()))
})

describe('a provider that checks calls against its description', () => {
  it('refuses a bad request and withholds its own broken reply', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    const runs = { count: 0 }
    providerRpc.describeService('summarize', {
      inputSchema: REQUEST,
      outputSchema: REPLY,
    })
    providerRpc.serve('summarize', summarize(runs), {
      validate: { requests: true, replies: true },
    })
    const call = (req: Req) =>
      peerRpc.call<Req, Resp>(provider.nodeId(), 'summarize', req)

    // A request the schema rejects: the handler does not run.
    const refused = await failure(() => call({ text: 7 }))
    expect(runs.count).toBe(0)
    expect(schemaViolation(refused)).toMatchObject({
      side: 'provider',
      direction: 'request',
    })
    const typed = classifyError(refused)
    expect(typed).toBeInstanceOf(RpcServerError)
    expect((typed as RpcServerError).status).toBe(0x8002)

    // A reply that breaks the provider's own schema is never a success.
    const withheld = await failure(() => call({ text: 'break' }))
    expect(runs.count).toBe(1)
    expect(schemaViolation(withheld)).toMatchObject({
      side: 'provider',
      direction: 'reply',
    })
    expect((classifyError(withheld) as RpcServerError).status).toBe(0x8003)

    expect(await call({ text: 'net' })).toEqual({ summary: 'net' })
  }, 30_000)

  it('refuses checks it cannot run, registering nothing', async () => {
    const { providerRpc } = await pair()
    const handler = summarize({ count: 0 })
    // Not described at all.
    expect(() =>
      providerRpc.serve('summarize', handler, { validate: { replies: true } }),
    ).toThrow(/nrpc:validate_failed: `summarize` is not described/)

    // Described with a reply schema only: request checks have nothing to
    // check against.
    providerRpc.describeService('summarize', { outputSchema: REPLY })
    expect(() =>
      providerRpc.serve('summarize', handler, {
        validate: { requests: true, replies: true },
      }),
    ).toThrow(/declares no request schema/)
    // The name is still free, and the checks it can run are accepted.
    providerRpc.serve('summarize', handler, { validate: { replies: true } })
  }, 30_000)
})

describe('a caller that checks calls against a description', () => {
  it('checks its own request and the reply it gets', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    const runs = { count: 0 }
    // This provider checks nothing: every verdict below is the caller's.
    providerRpc.describeService('summarize', {
      inputSchema: REQUEST,
      outputSchema: REPLY,
    })
    providerRpc.serve('summarize', summarize(runs))
    await provider.announceCapabilities({})
    await eventually<AnnouncedService>(
      () => peerRpc.serviceDescriptor(provider.nodeId(), 'summarize'),
      (s) => s.inputSchema !== undefined && s.whole,
    )

    // Compiled once, from what the provider announced.
    const validator: ServiceValidator = peerRpc.serviceValidator(
      provider.nodeId(),
      'summarize',
    )
    expect(validator.service).toBe('summarize')
    expect(validator.checksRequests && validator.checksReplies).toBe(true)
    const call = (req: Req, requests: boolean, replies: boolean) =>
      peerRpc.call<Req, Resp>(provider.nodeId(), 'summarize', req, {
        validate: { validator, requests, replies },
      })

    // Its own request: refused here, nothing sent.
    const own = await failure(() => call({ text: 7 }, true, true))
    expect(runs.count).toBe(0)
    expect(schemaViolation(own)).toMatchObject({
      side: 'caller',
      direction: 'request',
    })
    const typed = classifyError(own)
    expect(typed).toBeInstanceOf(RpcCodecError)
    expect((typed as RpcCodecError).direction).toBe('encode')

    // The reply: the provider answered with something it did not declare.
    const reply = await failure(() => call({ text: 'break' }, true, true))
    expect(runs.count).toBe(1)
    expect(schemaViolation(reply)).toMatchObject({
      side: 'caller',
      direction: 'reply',
    })
    expect((classifyError(reply) as RpcCodecError).direction).toBe('decode')

    expect(await call({ text: 'net' }, true, true)).toEqual({ summary: 'net' })

    // Each check is its own switch.
    expect(await call({ text: 'break' }, true, false)).toEqual({
      digest: 'not declared',
    })
    expect(await call({ text: 'net', mode: 'x' }, false, true)).toEqual({
      summary: 'net',
    })
    // The routed call honors the same option.
    const routed = await failure(() =>
      peerRpc.callService<Req, Resp>(
        'summarize',
        { text: 7 },
        { validate: { validator, requests: true } },
      ),
    )
    expect(schemaViolation(routed)?.side).toBe('caller')
  }, 30_000)

  // `validate` is honored or refused on every call that takes options. It
  // is never accepted and then ignored: a call that checked nothing would
  // look validated to whoever wrote it.
  it('checks retried and hedged calls, and refuses the shapes it cannot check', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    const runs = { count: 0 }
    providerRpc.serve('summarize', summarize(runs))
    const validator = compileServiceValidator('summarize', {
      inputSchema: REQUEST,
      outputSchema: REPLY,
    })
    const validate = { validate: { validator, requests: true, replies: true } }
    const retry = new RetryPolicy({ maxAttempts: 3, initialBackoffMs: 1 })
    const hedge = new HedgePolicy({ delayMs: 0, hedges: 0 })
    const target = provider.nodeId()

    for (const [name, call] of [
      [
        'callWithRetry',
        (req: Req) =>
          peerRpc.callWithRetry<Req, Resp>(target, 'summarize', req, validate, retry),
      ],
      [
        'callWithHedgeTo',
        (req: Req) =>
          peerRpc.callWithHedgeTo<Req, Resp>([target], 'summarize', req, validate, hedge),
      ],
    ] as const) {
      const before = runs.count
      // The request is checked once, and a bad one is not sent or retried.
      const own = await failure(() => call({ text: 7 }))
      expect(schemaViolation(own), name).toMatchObject({
        side: 'caller',
        direction: 'request',
      })
      expect(runs.count, name).toBe(before)
      // The reply is checked before it is returned.
      const reply = await failure(() => call({ text: 'break' }))
      expect(schemaViolation(reply), name).toMatchObject({
        side: 'caller',
        direction: 'reply',
      })
      expect(await call({ text: 'net' }), name).toEqual({ summary: 'net' })
    }

    // Client-streaming and duplex calls do not check bodies: the option is
    // refused, before anything is opened.
    await expect(
      peerRpc.callClientStream(target, 'summarize', validate),
    ).rejects.toThrow(/nrpc:validate_failed: callClientStream does not check bodies/)
    await expect(peerRpc.callDuplex(target, 'summarize', validate)).rejects.toThrow(
      /nrpc:validate_failed: callDuplex does not check bodies/,
    )
  }, 30_000)

  it('builds a validator from a description, and refuses what it cannot check', () => {
    const validator = compileServiceValidator('summarize', { outputSchema: REPLY })
    expect(validator.checksRequests).toBe(false)
    expect(validator.checksReplies).toBe(true)
    validator.checkReply(Buffer.from('{"summary":"s"}'))
    expect(() => validator.checkReply(Buffer.from('{"digest":"d"}'))).toThrow(
      /nrpc:codec_decode: net-schema-violation:reply: /,
    )
    // Not JSON matches no schema.
    expect(() => validator.checkReply(Buffer.from('not json'))).toThrow(
      /net-schema-violation:reply: the reply is not JSON/,
    )

    // Only JSON bodies can be checked.
    expect(() =>
      compileServiceValidator('svc', { outputSchema: REPLY, codec: 'postcard' }),
    ).toThrow(/nrpc:validate_failed: .*postcard/)
    // A schema may only refer to itself: nothing is ever fetched.
    expect(() =>
      compileServiceValidator('svc', {
        outputSchema: '{"$ref":"https://example.com/reply.json"}',
      }),
    ).toThrow(/nrpc:validate_failed: /)
  })

  it('an application\'s own use of the status is not a violation', () => {
    const own = new Error('nrpc:server_error: status=0x8002 message=out of stock')
    expect(schemaViolation(own)).toBeNull()
    // The marker has to agree with the status.
    const crossed = new Error(
      'nrpc:server_error: status=0x8002 message=net-schema-violation:reply: x',
    )
    expect(schemaViolation(crossed)).toBeNull()
    expect(schemaViolation(new Error('nrpc:timeout: elapsed_ms=5'))).toBeNull()
  })
})

describe('a stream is checked item by item', () => {
  type Tick = { seq?: number; oops?: number }
  /** Emits `count` ticks; item `badAt` breaks the item schema. */
  const ticks = async (
    req: { count: number; badAt?: number },
    sink: { send(item: Tick): boolean | Promise<boolean> | void },
  ): Promise<void> => {
    for (let seq = 0; seq < req.count; seq += 1) {
      await sink.send(seq === req.badAt ? { oops: seq } : { seq })
      await sleep(2)
    }
  }

  it('a provider withholds the first item its schema rejects', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    providerRpc.describeService('ticks', { outputSchema: TICK })
    providerRpc.serveStreaming('ticks', ticks, { validate: { replies: true } })

    const stream = await peerRpc.callStreaming<object, Tick>(
      provider.nodeId(),
      'ticks',
      { count: 6, badAt: 2 },
    )
    expect(await stream.next()).toEqual({ seq: 0 })
    expect(await stream.next()).toEqual({ seq: 1 })
    const verdict = await failure(() => stream.next())
    expect(schemaViolation(verdict)).toMatchObject({
      side: 'provider',
      direction: 'reply',
    })
    expect(await stream.next()).toBeNull()
    // A stream holds its mesh until it is closed, whatever ended it.
    await stream.close()

    // A stream whose items all match closes cleanly.
    const clean = await peerRpc.callStreaming<object, Tick>(
      provider.nodeId(),
      'ticks',
      { count: 3 },
    )
    const seqs: (number | undefined)[] = []
    for await (const item of clean) seqs.push(item.seq)
    expect(seqs).toEqual([0, 1, 2])
  }, 30_000)

  it('a caller gets the violation in place of the first item that fails', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    // This provider checks nothing.
    providerRpc.serveStreaming('ticks', ticks)
    const validator = compileServiceValidator('ticks', { outputSchema: TICK })

    const stream = await peerRpc.callStreaming<object, Tick>(
      provider.nodeId(),
      'ticks',
      { count: 50, badAt: 2 },
      { validate: { validator, replies: true } },
    )
    expect(await stream.next()).toEqual({ seq: 0 })
    expect(await stream.next()).toEqual({ seq: 1 })
    const broken = await failure(() => stream.next())
    expect(schemaViolation(broken)).toMatchObject({
      side: 'caller',
      direction: 'reply',
    })
    // The first error is the last item.
    expect(await stream.next()).toBeNull()

    // Without the check the same stream is passed through as it is.
    const unchecked = await peerRpc.callStreaming<object, Tick>(
      provider.nodeId(),
      'ticks',
      { count: 4, badAt: 2 },
    )
    const items: Tick[] = []
    for await (const item of unchecked) items.push(item)
    expect(items).toHaveLength(4)
    expect(items[2]).toEqual({ oops: 2 })

    // Asking to check requests with no request schema is refused before
    // anything is sent.
    await expect(
      peerRpc.callStreaming(provider.nodeId(), 'ticks', { count: 1 }, {
        validate: { validator, requests: true },
      }),
    ).rejects.toThrow(/nrpc:validate_failed: `ticks` declares no request schema/)
  }, 30_000)
})
