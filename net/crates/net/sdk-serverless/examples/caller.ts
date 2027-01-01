// Calls a capability with a bearer token.
import { ServerlessClient } from "@net-mesh/serverless";

const client = new ServerlessClient({
  forward: { url: process.env["NET_FORWARD_URL"]!, key: process.env["NET_FORWARD_KEY"]! },
  credential: { token: process.env["NET_TOKEN"]! },
});

export async function readOrder(organization: string, id: string): Promise<unknown> {
  const result = await client.invoke({
    organization,
    capability: "orders.read",
    payload: new TextEncoder().encode(JSON.stringify({ id })),
    deadlineMs: 5_000,
  });
  switch (result.outcome) {
    case "ok":
      return JSON.parse(new TextDecoder().decode(result.payload));
    case "unknown":
      // It may have run. Reading twice does no harm, so this caller could ask again. One that pays could not.
      throw new Error(`no answer: ${result.reason}`);
    case "app_error":
      throw new Error(`${result.code}: ${result.message}`);
    case "denied":
      throw new Error(`not admitted: ${result.reason}`);
    case "refused":
      throw new Error(`did not run: ${result.code}`);
  }
}
