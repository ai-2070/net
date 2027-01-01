// Registers a deployment, and keeps it registered. Run `register` when you deploy and `renew` on a schedule that is
// well inside the lease: nothing else notices when a deployment is no longer there.
import { ForwardError, ServerlessClient } from "@net-mesh/serverless";

const client = new ServerlessClient({
  forward: { url: process.env["NET_FORWARD_URL"]!, key: process.env["NET_FORWARD_KEY"]! },
  credential: { deployment: "orders", workloadKey: process.env["NET_WORKLOAD_KEY"]! },
});
const capability = "orders.read";

export async function register(endpoint: string): Promise<number> {
  const offer = { capability, endpoint, access: "same_org" } as const;
  try {
    return (await client.register(offer)).generation;
  } catch (error) {
    // It was registered before. The refusal names the generation that this one replaces.
    if (!(error instanceof ForwardError) || error.currentGeneration === undefined) throw error;
    return (await client.register({ ...offer, replacesGeneration: error.currentGeneration })).generation;
  }
}

export async function renew(generation: number): Promise<void> {
  const { warnings } = await client.renew({ capability, generation });
  for (const w of warnings) console.warn(`${w.what} of ${w.deployment} ends ${new Date(w.expires_at).toISOString()}: ${w.renew_with}`);
}
