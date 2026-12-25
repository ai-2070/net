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

It starts four simulated sites and listens on `127.0.0.1:8080`, or where
`--listen` says.

```sh
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer local-key" -H "Content-Type: application/json" \
  -d '{"model": "small", "stream": true, "max_tokens": 32,
       "messages": [{"role": "user", "content": "hello"}]}'
```

`system_fingerprint` names the site that answered.

## With real servers

Give each server that speaks OpenAI's HTTP API, such as vLLM or LM Studio, as a
site: its name, its URL, its own name for the model, and how many requests it
runs at once.

```sh
NET_INGRESS_KEY=local-key cargo run -- --model qwen \
  --server pc-4090 http://192.168.1.20:8000 Qwen/Qwen3-8B 16 \
  --server pc-4080 http://192.168.1.21:1234 qwen3-8b 4
```

Clients ask for `qwen`. Requests and answers pass through unchanged, apart from
the model's name and `system_fingerprint`.

- The last number is vLLM's `--max-num-seqs`, or the parallel requests set in LM
  Studio. A wrong number makes the estimated waits wrong.
- A server does not say how long a request will wait, so the site estimates it
  from the requests ahead and what the last ones took.
- vLLM's metrics also show requests that reach it some other way. LM Studio has
  none, so send it nothing else.
- Set `NET_SERVER_KEY` if the servers want an API key. URLs are plain `http`.

Every Net node still runs in this one process, which reaches the servers over
HTTP.

## What it does

- `POST /v1/chat/completions`, streaming or whole, and `GET /v1/models`.
- `prompt_cache_key`: requests with the same key go back to the site that last
  read the prompt, unless waiting there costs more than reading it again.
- Every site full: `503` with `Retry-After`, sent before any body.
- The client hangs up: the call is cancelled at the site and not billed.
- A failure after the first token: an `error` event and no `[DONE]`.

## What it does not do

- Without `--server` the clusters are simulated: the text is filler and prompt
  tokens are counted as words.
- One shared key and no TLS. Put it behind your own gateway.
- The site list is fixed at start.
