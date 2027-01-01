// SPDX-License-Identifier: MIT OR Apache-2.0
// A project that uses the published shape of `@net-mesh/serverless`. `tests/npm.rs` copies it next to an installed
// tarball and runs it, with one JSON argument:
//
//   { "serve": {...} }  a Lambda function behind something like a function URL. Prints its port.
//   { "client": {...}, "calls": [[method, ...arguments], ...] }  a caller. Prints one result per call.

import { readFileSync } from "node:fs";
import { createServer } from "node:https";
import { AppError, ServerlessClient } from "@net-mesh/serverless";
import { createLambdaHandler } from "@net-mesh/serverless/lambda";

const input = JSON.parse(process.argv[2]);
const text = (bytes) => new TextDecoder().decode(bytes);
const bytes = (value) => new TextEncoder().encode(typeof value === "string" ? value : JSON.stringify(value));

async function one(client, [method, ...args]) {
  if (method === "invoke") args[0].payload = bytes(args[0].payload);
  try {
    const result = await client[method](...args);
    return result?.payload === undefined ? (result ?? null) : { ...result, payload: text(result.payload) };
  } catch (error) {
    return { error: error.code ?? String(error), current: error.currentGeneration };
  }
}

if (input.client) {
  const client = new ServerlessClient(input.client);
  const results = [];
  for (const call of input.calls) results.push(await one(client, call));
  console.log(JSON.stringify(results));
}

if (input.serve) {
  const { forwardKey, deployment, workloadKey, cert, key } = input.serve;
  let runs = 0;
  const handler = createLambdaHandler({
    forwardKey,
    deployment,
    capabilities: {
      "fn.echo": (payload, { caller, callId, deadlineAt }) =>
        bytes({ said: text(payload), caller, callId, left: deadlineAt - Date.now(), runs: ++runs }),
      "fn.fails": () => {
        throw new AppError(0x8123, "no such order");
      },
      "fn.throws": () => {
        throw new Error("a secret of ours");
      },
      "fn.slow": () => new Promise((done) => setTimeout(() => done(bytes("late")), 3_000)),
      // Calls something itself, with this deployment's own credential.
      "fn.relay": async (payload, { caller }) => {
        const { url, call } = JSON.parse(text(payload));
        const client = new ServerlessClient({ forward: { url, key: forwardKey }, credential: { deployment, workloadKey } });
        return bytes({ for: caller.entity, result: await one(client, ["invoke", call]) });
      },
    },
  });
  // What a function URL does: it turns the request into an event, and the result into an answer.
  const server = createServer({ cert: readFileSync(cert), key: readFileSync(key) }, async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const result = await handler({
      rawPath: request.url,
      headers: request.headers,
      body: Buffer.concat(chunks).toString("base64"),
      isBase64Encoded: true,
      requestContext: { http: { method: request.method } },
    });
    response.writeHead(result.statusCode, result.headers).end(result.body);
  });
  server.listen(0, "127.0.0.1", () => console.log(server.address().port));
}
