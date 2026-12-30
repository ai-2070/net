// Two programs that know nothing of each other meet on an open mesh.
//
// An open mesh is one that anybody may join with its public descriptor.
// `MeshNode.joinOpen` is the whole of it: the program gets an identity there,
// which it keeps, and a hub that carries it to everybody else. Nobody exchanges
// keys or addresses, and no hub operator is asked.
//
// The other side of that: whoever is on the mesh can call what you serve.
//
// `NET_OPEN_MESH` names the mesh, as `<descriptor file or text>#<root key>`.
// For one of your own on this machine, from a checkout of Net:
//
//     cargo run -p net-mesh-sdk --example open_mesh_hub
//
// Expected final line: `RESULT ok mesh=street path=relayed`

import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { MeshNode } from '@net-mesh/sdk';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function main(): Promise<void> {
  const mesh = process.env.NET_OPEN_MESH;
  if (!mesh) throw new Error('NET_OPEN_MESH is not set');
  // Only so that the example leaves nothing behind. Without `stateDir` the
  // identity is kept beside the CLI's state, and the next run has it again.
  const tmp = mkdtempSync(join(tmpdir(), 'openmesh-'));

  const greeter = await MeshNode.joinOpen({ mesh, app: 'greeter', stateDir: join(tmp, 'greeter') });
  const server = greeter.rpc();
  const serving = server.serve<string, string>('greet', (who) => `hello ${who}`);

  // Usually another machine.
  const caller = await MeshNode.joinOpen({ mesh, app: 'caller', stateDir: join(tmp, 'caller') });
  const client = caller.rpc();
  const deadline = Date.now() + 20_000;
  let provider: bigint | undefined;
  while ((provider = client.findServiceNodes('greet')[0]) === undefined) {
    if (Date.now() > deadline) throw new Error('nobody serves `greet`');
    await sleep(100);
  }

  // Both are attached to the hub and not to each other. This opens a session
  // between them, encrypted end to end; the hub only carries it.
  const path = await caller.ensureSession(provider);
  console.log(await client.call<string, string>(provider, 'greet', 'stranger'));
  console.log(`RESULT ok mesh=${caller.openMeshStatus()?.mesh} path=${path}`);

  client.raw.close();
  await caller.shutdown();
  await serving.close();
  server.raw.close();
  await greeter.shutdown();
  rmSync(tmp, { recursive: true, force: true });
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
