// A Lambda function behind a function URL that offers one capability.
import { AppError } from "@net-mesh/serverless";
import { createLambdaHandler } from "@net-mesh/serverless/lambda";

const orders = new Map([["7", { id: "7", total: 42 }]]);

export const handler = createLambdaHandler({
  forwardKey: process.env["NET_FORWARD_KEY"]!,
  deployment: "orders",
  capabilities: {
    "orders.read": (payload, { caller }) => {
      const { id } = JSON.parse(new TextDecoder().decode(payload)) as { id: string };
      const order = orders.get(id);
      if (order === undefined) throw new AppError(0x8002, "no such order");
      console.log(`${caller.acting_org} read order ${id}`);
      return new TextEncoder().encode(JSON.stringify(order));
    },
  },
});
