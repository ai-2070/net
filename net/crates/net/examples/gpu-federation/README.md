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
- When a site starts, it sends its server a few short requests to measure how fast
  it reads and writes, prints both, and announces them. A new conversation goes to
  the idle site that would read its prompt first. Start a site while its server is
  otherwise idle, or it will look slow. With LM Studio, this also loads the model.
- vLLM's metrics also show requests that reach it some other way. LM Studio has
  none, so send it nothing else.
- Set `NET_SERVER_KEY` if the servers want an API key. URLs are plain `http`.

Every Net node runs in this one process, which reaches the servers over HTTP. To
have Net carry the traffic between machines, read on.

## On separate machines

A site runs next to its server and reaches it on `localhost`, so the server need
not be open to the network. The ingress runs anywhere that reaches the sites.

1. Build once per operating system with `cargo build --release`. The program is
   `target/release/net-gpu-ingress`. On Windows, Rust needs the Visual Studio C++
   build tools.

2. On one machine, create the organization. Give each site the address that the
   ingress will reach it at, with a free UDP port:

   ```sh
   net-gpu-ingress init nodes pc-4090=192.168.1.20:7000 pc-4080=192.168.1.21:7000
   ```

   It writes `pc-4090.json`, `pc-4080.json` and `ingress.json` into `nodes`. **Each
   file is a secret**: whoever holds it is that node. Copy each to its machine, into
   a folder only you can read, and delete the original.

3. On each server's machine, start its site. In PowerShell on Windows, the first
   line opens the port once, as administrator:

   ```powershell
   New-NetFirewallRule -DisplayName "Net site" -Direction Inbound -Protocol UDP -LocalPort 7000 -Action Allow -Profile Private
   .\net-gpu-ingress.exe site pc-4090.json --model qwen --gpu "RTX 4090" --server http://localhost:8000 Qwen/Qwen3-8B 16
   ```

4. Start the ingress:

   ```powershell
   $env:NET_INGRESS_KEY = "local-key"
   .\net-gpu-ingress.exe ingress ingress.json --model qwen
   ```

Before the first start, have each machine checked, as below.

Start them in any order: the ingress keeps dialing, and uses a site once it
answers. Until then a request gets `502`. Any of them can restart.

- Each node keeps its state in a folder beside its file, such as
  `pc-4090.state`. Keep the two together. Only one program can use a file at a
  time; a second one says that it is already in use.
- When a machine's address changes, edit it in `ingress.json`. A host name works
  too.
- The files are good for 30 days. After that, or to add a site, run `init` into a
  new folder and replace all of them.
- If a site is never used, run `check ingress`.

### Check each machine

Both commands print a line for each thing they try and, for what is wrong, how to
fix it. They exit with 1 if anything would keep the node from working.

On each server's machine, before its site starts:

```powershell
.\net-gpu-ingress.exe check site pc-4090.json --server http://localhost:8000 Qwen/Qwen3-8B 16
```

It tries the file, the port, the server and its model, measures how fast the
server reads and writes, and counts how many requests it runs at once.

On the ingress's machine, with the sites running and the ingress stopped:

```powershell
.\net-gpu-ingress.exe check ingress ingress.json --model qwen
```

It reaches every site, has each answer a request, and makes sure that each says
how long a request would wait. Only this shows a firewall that is in the way.

### Compare routing with taking turns

With the sites running and the ingress stopped:

```powershell
.\net-gpu-ingress.exe load ingress.json --model qwen --users 16
```

It holds the same conversations three ways and prints the time to the first word
and to the whole answer for each:

- **requests in turn**: each request goes to the next site, as with a plain load
  balancer.
- **conversations in turn**: each conversation stays at the site it was dealt.
- **routed by Net**: as the ingress would.

All three go through Net, so they differ only in who picks the site. Each runs
twice for 60 seconds, in a different order; `--rounds` and `--seconds` change
that. Use more `--users` than your servers run at once, or nothing ever waits and
the three come out alike.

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
- The site list is fixed at start. On separate machines, `init` fixes it.
