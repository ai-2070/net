// Joining an open mesh with one call. A hub from the Rust SDK's
// `open_mesh_hub` example, and two programs on it that know nothing of each
// other. Needs a Rust toolchain for the hub.

import { type ChildProcess, spawn } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'

import { NetMesh } from '../index'
import { TypedMeshRpc } from '../mesh_rpc'

const crateRoot = resolve(__dirname, '../../..')
const sleep = (ms: number) => new Promise((done) => setTimeout(done, ms))

describe.skipIf(typeof NetMesh.joinOpen !== 'function')('an open mesh', () => {
  let dir: string
  let hub: ChildProcess
  let street: string

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'open-mesh-'))
    const args = 'run -q -p net-mesh-sdk --features net,cortex,fixtures --example open_mesh_hub'
    hub = spawn('cargo', args.split(' '), {
      cwd: crateRoot,
      stdio: ['pipe', 'pipe', 'inherit'],
    })
    street = await new Promise<string>((started, failed) => {
      createInterface({ input: hub.stdout! }).once('line', started)
      hub.once('error', failed)
      hub.once('exit', () => failed(new Error('the hub did not start')))
    })
  }, 600_000)

  afterAll(() => {
    hub?.stdin?.end()
    if (dir) rmSync(dir, { recursive: true, force: true })
  })

  const program = (app: string) =>
    NetMesh.joinOpen({ mesh: street, app, stateDir: join(dir, app) })

  it('puts two programs on it, and one calls the other', async () => {
    const greeter = await program('greeter')
    let caller = await program('caller')
    const status = caller.openMeshStatus()
    expect(status?.mesh).toBe('street')
    expect(status?.hub).toBe(greeter.openMeshStatus()?.hub)

    const server = TypedMeshRpc.fromMesh(greeter)
    const client = TypedMeshRpc.fromMesh(caller)
    const served = server.serve<string, string>('greet', (who) => `hello ${who}`)
    const deadline = Date.now() + 20_000
    while (!client.findServiceNodes('greet').includes(greeter.nodeId())) {
      expect(Date.now(), 'the caller never heard of it').toBeLessThan(deadline)
      await sleep(100)
    }
    // Nobody introduced them; the hub carries the session.
    expect(await caller.ensureSession(greeter.nodeId())).toBe('relayed')
    await caller.proveIdentityTo(greeter.nodeId())
    expect(await client.call(greeter.nodeId(), 'greet', 'stranger')).toBe('hello stranger')

    // A refused shutdown leaves the node on the mesh.
    await expect(caller.shutdown()).rejects.toThrow('outstanding references')
    expect(caller.openMeshStatus()?.hub).toBe(status?.hub)

    // One identity, one running program.
    await expect(program('caller')).rejects.toThrow('in use by another process')
    const was = caller.nodeId()
    client.raw.close()
    await caller.shutdown()
    expect(caller.openMeshStatus()).toBeNull()
    caller = await program('caller')
    expect(caller.nodeId()).toBe(was)
    await caller.shutdown()
    await served.close()
    server.raw.close()
    await greeter.shutdown()
  }, 60_000)

  it('says what cannot be joined', async () => {
    const stateDir = join(dir, 'none')
    const bad = (mesh: string, app: string) => NetMesh.joinOpen({ mesh, app, stateDir })
    await expect(bad('./street.mesh', 'app')).rejects.toThrow('root key')
    await expect(bad('street', 'a/b')).rejects.toThrow('1-64 characters')
  })
})
