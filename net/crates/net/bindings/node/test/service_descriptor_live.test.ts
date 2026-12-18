// Describing an nRPC service through the Node binding, and reading the
// description from a peer (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 5).
//
// Two nodes over real loopback UDP in one process, plus the shared
// vectors every binding reads.

import { readFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

import { afterEach, describe, expect, it } from 'vitest'

import {
  serviceSchemaFingerprint,
  TypedMeshRpc,
  type AnnouncedService,
  type ServiceDescriptor,
} from '../mesh_rpc'

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const binding: any = await import('../index')
const { NetMesh, MeshRpc } = binding

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Mesh = any

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

const REPLY = JSON.stringify({
  properties: { summary: { type: 'string' } },
  type: 'object',
})

let pskCounter = 0
const nextPsk = () =>
  (0xd0 + (pskCounter += 1)).toString(16).padStart(2, '0').repeat(32)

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

/** Poll `read` until it yields a value `want` accepts. */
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

afterEach(async () => {
  rpcs.splice(0).forEach((rpc) => rpc.raw.close())
  await Promise.all(meshes.splice(0).map((m) => m.shutdown()))
})

describe('a described service through the Node binding', () => {
  it('a peer reads what a discovered service returns', async () => {
    const { provider, providerRpc, peerRpc } = await pair()

    const description = providerRpc.describeService('summarize', {
      outputSchema: REPLY,
      contract: '2',
    })
    expect(description.service).toBe('summarize')
    providerRpc.serve('summarize', async (req: { text: string }) => ({
      summary: req.text,
    }))
    providerRpc.serve('plain', async () => ({}))
    await provider.announceCapabilities({})

    const found = await eventually<AnnouncedService>(
      () => peerRpc.serviceDescriptor(provider.nodeId(), 'summarize'),
      (s) => s.outputSchema !== undefined && s.whole,
    )
    expect(found.outputSchema).toBe(REPLY)
    expect(found.contract).toBe('2')
    // `serve` speaks JSON, so the description says so without being told.
    expect(found.codec).toBe('json')
    expect(found.fingerprint).toBe(
      serviceSchemaFingerprint({ outputSchema: REPLY, codec: 'json' }),
    )

    // A service that declares nothing is announced, with nothing declared.
    const plain = await eventually<AnnouncedService>(
      () => peerRpc.serviceDescriptor(provider.nodeId(), 'plain'),
      () => true,
    )
    expect(plain.contract).toBeUndefined()
    expect(plain.outputSchema).toBeUndefined()
    expect(plain.whole).toBe(true)
    // One the provider does not serve is not announced at all.
    expect(peerRpc.serviceDescriptor(provider.nodeId(), 'absent')).toBeNull()

    expect(peerRpc.serviceDescriptors('summarize')).toEqual([
      { nodeId: provider.nodeId(), service: found },
    ])
    const names = peerRpc.nodeServices(provider.nodeId()).map((s) => s.name)
    expect(names).toEqual(expect.arrayContaining(['plain', 'summarize']))
  }, 30_000)

  it('closing the description leaves the service announced by name', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    const description = providerRpc.describeService('summarize', {
      contract: '2',
    })
    providerRpc.serve('summarize', async () => ({}))
    await provider.announceCapabilities({})
    await eventually<AnnouncedService>(
      () => peerRpc.serviceDescriptor(provider.nodeId(), 'summarize'),
      (s) => s.contract === '2',
    )

    description.close()
    description.close()
    expect(description.isClosed()).toBe(true)
    await provider.announceCapabilities({})
    const after = await eventually<AnnouncedService>(
      () => peerRpc.serviceDescriptor(provider.nodeId(), 'summarize'),
      (s) => s.contract === undefined,
    )
    expect(after.codec).toBeUndefined()
    expect(peerRpc.findServiceNodes('summarize')).toContain(provider.nodeId())
  }, 30_000)

  // Phase 9: a caller names the contract it wants as a request header,
  // beside `net-where`, and routing keeps only providers on it.
  it('a call is routed by contract', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    providerRpc.describeService('summarize', { outputSchema: REPLY, contract: '2' })
    providerRpc.serve('summarize', async (req: { text: string }) => ({
      summary: req.text,
    }))
    await provider.announceCapabilities({})
    await eventually<AnnouncedService>(
      () => peerRpc.serviceDescriptor(provider.nodeId(), 'summarize'),
      (s) => s.contract === '2' && s.whole,
    )

    const on = (contract: string) => ({
      requestHeaders: [
        { name: 'net-service-contract', value: Buffer.from(contract) },
      ],
    })
    const call = (opts?: object) =>
      peerRpc.callService<{ text: string }, { summary: string }>(
        'summarize',
        { text: 'net' },
        opts,
      )

    expect(await call(on('2'))).toEqual({ summary: 'net' })
    // No contract named: routed as before.
    expect(await call()).toEqual({ summary: 'net' })
    // A provider exists, none on contract 9: said distinctly.
    await expect(call(on('9'))).rejects.toThrow(
      /no provider matches the selector: 1 node\(s\) advertise `nrpc:summarize`, none with contract `9`/,
    )
  }, 30_000)

  it('refuses what cannot be announced, and a second description', async () => {
    const { providerRpc } = await pair()
    expect(() =>
      providerRpc.describeService('svc', { outputSchema: 'not json' }),
    ).toThrow(/nrpc:describe_failed.*output schema is not a JSON Schema/)
    expect(() =>
      providerRpc.describeService('svc', { contract: 'TWO' }),
    ).toThrow(/nrpc:describe_failed.*contract/)

    providerRpc.describeService('svc', { contract: '1' })
    expect(() =>
      providerRpc.describeService('svc', { contract: '2' }),
    ).toThrow(/nrpc:describe_failed.*already described/)
  }, 30_000)

  it('a description outlives its handle until the mesh shuts down', async () => {
    const { provider, providerRpc, peerRpc } = await pair()
    // Not kept: the node holds the description, as it holds a serve
    // registration, so it does not depend on when V8 collects the handle.
    providerRpc.describeService('summarize', { contract: '2' })
    providerRpc.serve('summarize', async () => ({}))
    await provider.announceCapabilities({})
    await eventually<AnnouncedService>(
      () => peerRpc.serviceDescriptor(provider.nodeId(), 'summarize'),
      (s) => s.contract === '2',
    )
    // And it does not keep the mesh from shutting down (afterEach).
  }, 30_000)
})

describe('the shared service-descriptor vectors', () => {
  const fixture = JSON.parse(
    readFileSync(
      resolve(
        dirname(fileURLToPath(import.meta.url)),
        '../../../tests/cross_lang_capability/service_descriptor.json',
      ),
      'utf8',
    ),
  ) as {
    cases: {
      name: string
      descriptor: {
        input_schema?: string
        output_schema?: string
        codec?: string
        contract?: string
      }
      fingerprint: string | null
    }[]
  }

  it('produce the fingerprint every binding produces', () => {
    expect(fixture.cases.length).toBeGreaterThanOrEqual(5)
    for (const c of fixture.cases) {
      const descriptor: ServiceDescriptor = {
        inputSchema: c.descriptor.input_schema,
        outputSchema: c.descriptor.output_schema,
        codec: c.descriptor.codec,
        contract: c.descriptor.contract,
      }
      expect(serviceSchemaFingerprint(descriptor), c.name).toBe(c.fingerprint)
    }
  })
})
