# GPU federation over HTTP

An OpenAI-style endpoint in front of a [GPU federation](../../sdk/examples/gpu_federation)
ingress node. A serverless function calls it with plain HTTP and needs no Net code.

```text
serverless function ──HTTP──▶ this process (a Net node) ──org call──▶ the readiest site
```

## Run it

```sh
cd net/crates/net/examples/gpu-federation
NET_INGRESS_KEY=local-key cargo run
```

It starts four simulated sites and listens on `127.0.0.1:8080`. Pass another
address as the first argument.

```sh
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer local-key" -H "Content-Type: application/json" \
  -d '{"model": "small", "stream": true, "max_tokens": 32,
       "messages": [{"role": "user", "content": "hello"}]}'
```

`system_fingerprint` names the site that answered.

## What it does

- `POST /v1/chat/completions`, streaming or whole, and `GET /v1/models`.
- `prompt_cache_key`: requests with the same key go back to the site that last
  read the prompt, unless waiting there costs more than reading it again.
- Every site full: `503` with `Retry-After`, sent before any body.
- The client hangs up: the call is cancelled at the site and not billed.
- A failure after the first token: an `error` event and no `[DONE]`.

## What it does not do

- The clusters are simulated, so the text is filler and prompt tokens are counted
  as words. Message content must be a string.
- One shared key and no TLS. Put it behind your own gateway.
- The site list is fixed at start.
