// SPDX-License-Identifier: MIT OR Apache-2.0
// AWS Lambda behind a function URL. Only the event is Lambda's: the rest is `createHandler`.

import { createHandler, type HandlerOptions } from "./handler.js";

/** What is used of a function URL's event, payload format 2.0. */
export interface FunctionUrlEvent {
  rawPath?: string;
  headers?: Record<string, string | undefined>;
  body?: string;
  isBase64Encoded?: boolean;
  requestContext: { http: { method: string } };
}

export interface FunctionUrlResult {
  statusCode: number;
  headers: Record<string, string>;
  body: string;
}

/** Turn a web handler into one for a Lambda function URL. Response streaming has to be off. */
export function toLambda(handler: (request: Request) => Promise<Response>): (event: FunctionUrlEvent) => Promise<FunctionUrlResult> {
  return async (event) => {
    const headers = new Headers();
    for (const [name, value] of Object.entries(event.headers ?? {})) {
      if (value !== undefined) headers.set(name, value);
    }
    const { method } = event.requestContext.http;
    const hasBody = method !== "GET" && method !== "HEAD";
    const body = Buffer.from(event.body ?? "", event.isBase64Encoded === true ? "base64" : "utf8");
    // The host is not looked at: what a delivery is for is in what the forward signed.
    const response = await handler(
      new Request(new URL(event.rawPath ?? "/", "https://lambda.invalid"), { method, headers, ...(hasBody ? { body } : {}) }),
    );
    return { statusCode: response.status, headers: Object.fromEntries(response.headers), body: await response.text() };
  };
}

/** `createHandler` for a Lambda function URL. */
export function createLambdaHandler(options: HandlerOptions): (event: FunctionUrlEvent) => Promise<FunctionUrlResult> {
  return toLambda(createHandler(options));
}
