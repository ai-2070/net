# @net-mesh/serverless

Offer and call [Net](https://github.com/ai-2070/net) capabilities from serverless functions.

A function cannot hold a mesh session while it is not running. A **forward**, a process that your organization
runs, holds one for it. This package talks to the forward over HTTPS. It has no dependencies, no native code, and
needs only `fetch` and WebCrypto with Ed25519 (Node 22 or later).

Each side pins the forward's public key. The client believes no reply that this key did not sign, and the handler
runs nothing that it did not sign.

## Call

```ts
import { ServerlessClient } from "@net-mesh/serverless";

const client = new ServerlessClient({
  forward: { url: "https://forward.example.com", key: FORWARD_KEY },
  credential: { token: TOKEN }, // or { deployment, workloadKey }
});
const result = await client.invoke({ organization, capability: "orders.read", payload, deadlineMs: 5_000 });
```

`result.outcome` says what happened, and above all whether the provider's code ran:

| `outcome` | Did it run? |
|---|---|
| `ok` | Yes |
| `app_error` | Yes, and it failed |
| `refused`, `denied` | No |
| `unknown` | **Perhaps.** Repeat it only if running it twice does no harm |

The client never sends an invocation twice by itself.

## Provide, on AWS Lambda

```ts
import { createLambdaHandler } from "@net-mesh/serverless/lambda";

export const handler = createLambdaHandler({
  forwardKey: FORWARD_KEY,
  deployment: "orders",
  capabilities: { "orders.read": async (payload, { caller, signal }) => read(payload) },
});
```

Put it behind a function URL with response streaming off and `AuthType` `NONE`. The forward does not sign requests with
AWS credentials, so a URL with IAM in front refuses every delivery. What protects your code is the forward's own
signature, which the handler checks before it runs anything: nobody can forge a delivery. (Repeating a real one is
another matter, see below.) It does not keep others from reaching the URL: each such
request starts the function, is refused, and costs you a little. If that matters, put a rate limit in front. Limiting
the function's concurrency bounds the cost, too, but turns real deliveries away once it is used up: their callers are
told `refused`, and nothing is sent again.
`createHandler` gives the same as a web handler, from
`Request` to `Response`. [`examples`](examples) has a whole provider, a caller, and the registration.

## What you have to know

- **A bearer token is as good as a password.** Whoever has it can use it until it ends or is revoked. Only the
  signed credential of a deployment protects against a token that leaks.
- **A registration ends unless it is renewed.** Renew it on a schedule, not only when you deploy.
- **Registering again** at a deploy leaves running calls alone, unless it changes `access` or the registration was
  withdrawn in between. Then their callers are told `unknown`.
- **A delivery could arrive twice.** An instance remembers what it has run, but instances do not share that memory.
  Within half a minute, somebody who can read the delivery inside TLS could bring it to another instance. If your
  handler has effects, recognize a repeat by `callId`.
- **Payloads** are 1 MiB at most, or up to 4 MiB if the forward, the client and the handler all say so.
