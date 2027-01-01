---
title: CLI Reference
description: "The net-mesh binary exposes the substrate's operator surface."
---
# CLI Reference

For a runnable two-node loopback publisher/consumer example, see the
[CLI capability journey](https://github.com/ai-2070/net/blob/master/net/crates/net/cli/tests/fixtures/README.md).
`wrap --listen` starts the first publisher without a peer, defaults to loopback,
and requires a PSK and identity. Its `wrapped` event includes live connection
details for a consumer; local pins do not override provider authorization.
The guide also exercises native typed calls and generated Python consumption,
then reproduces Python/TypeScript artifacts offline after provider shutdown.
The contract example uses a public test service; a separate protected native
leg proves same-org denial-before-effect and authorized native/generated Python
calls through a Rust SDK fixture adapter, using an offline contract.

The `net-mesh` binary provides capability hosting/consumption, typed contract generation, local stores, and offline authority tools. `wrap` hosts a stdio MCP server as mesh capabilities; `mcp serve` bridges mesh capabilities to a local MCP client. `daemon` only lists a temporary snapshot: there is no `daemon run` command.

Managed nodes are a separate surface: `up` runs one long-lived node per profile in the foreground, `down` drains and stops exactly that node, and `node status` reports it. This is not the temporary supervisor below; see [Managed nodes, join links and leave](#managed-nodes-join-links-and-leave).

The `net-mesh` binary is produced by the `net-cli` crate (kept separate so library consumers don't pay the `clap` build cost). Install it with `cargo install net-cli`, or build from source with `cargo build --release -p net-cli` and run from `target/release/net-mesh`.

Execution scope is command-specific. Identity/org/subnet issuance, capability announcement artifacts, and saved typegen input are offline. NetDB, MCP pins, forwarding policy, and staged transfers use local persistent files. Transfer receive/admin, live typegen, and remote aggregator operations use explicit mesh attachment; mesh attachment does not make the Deck client remote.

For admin/ICE, snapshot, audit/log/failures, peer/daemon listings, capability reads, subnet topology reads, gateway/channel reads, and local aggregator inspection: **Starts a temporary supervisor for this command; does not inspect a running node.** These operations require `--local` and disclose scope on stderr, including with `--quiet`. Admin `--dry-run` remains an offline preview without this requirement; ICE simulation requires it. Gateway export is unsupported. Profile `endpoint` accepts only `in-process`; it does not provide remote Deck attachment. For `aggregator ls`, a complete remote target from flags or profile selects remote RPC; combining `--local` with explicit remote targeting is refused. Commands that address this profile's managed node — `invite *`, `channel serve/status/publish/leave`, `subnet join/leave/activate`, `org join/leave/members` and `node status` — talk to the running `up` node through its authenticated local control endpoint (`--state-dir`), not a temporary supervisor.

Migration: a script that previously ran `net-mesh peer ls` must use `net-mesh peer ls --local` only if it intentionally wants a fresh development snapshot. The old invocation now fails with exit 2 and no result payload. No remote Deck alternative is implied. Offline issuance, persistent stores, and real remote clients keep their existing syntax and scope.

Explicit `--timeout <duration>` currently bounds remote aggregator `ls/query/spawn/scale`, transfer `ls/status/cancel/recv-blob`, live typegen `generate/snapshot` acquisition, and `mcp serve`/`wrap` startup with one absolute budget across dispatch/configuration, connection and RPC/discovery work. Typegen rendering and output writes run outside cancellation after acquisition succeeds; wall-clock completion can exceed the budget. Zero budget refuses before execution; expiry exits 7 without success output. Remote effects may already have committed; the CLI does not retry the operation. Omission preserves existing command/SDK limits, not the formerly advertised but unenforced global `30s` default. Other commands, including transfer directory receive/staging, offline typegen, local modes and target inspection, reject explicit timeouts before effects; other service startup and remote commands remain follow-up work.

For `wrap`, startup also includes child MCP initialization, tool discovery and publication. Startup timeout drops the managed direct child and emits no `wrapped` event. Once published, the provider and subsequent refreshes outlive the startup budget. This is not a process-tree supervisor for arbitrary descendants launched by the wrapped program.

For `mcp serve`, the budget ends when the shim is ready to process protocol input. It covers identity loading and mesh attachment, not waiting for the client's initialize request or the running session. Startup failure emits no protocol output; a started shim continues until EOF or operator shutdown.

Blob receive applies the same deadline to attachment and each network wait. Disk writes count toward elapsed budget but are not cancelled; final rename proceeds normally after the complete stream is acquired. Timeout leaves the destination unchanged but may leave `<out>.partial.<nonce>` staging bytes. This is not a resumable download or a guarantee that total wall-clock time stays within the budget.

One-shot output defaults to table on a TTY and JSON otherwise; streams default to text/NDJSON. ICE commits emit one `{preview, commit}` result; the pre-confirmation preview goes to stderr, and failure/refusal emits no success payload on stdout. `--yes` skips the ICE prompt in TTY and non-TTY use without bypassing signature or policy checks. Without it, TTY use requires typed `YES` and unattended commits exit 8. Dry-run retains its preview-only shape without confirmation. `mcp serve` stdout is protocol traffic, not ordinary command JSON.

ICE script migration: replace `jq -s '.[1].commit_id'` with `jq '.commit.commit_id'`. Successful simulation data is under `.preview`; dry-run still exposes `.blast_hash` at the top level. Stderr previews are not commit receipts.

`--no-color` is global. `$NO_COLOR` is honored per [the convention](https://no-color.org): color is disabled when the variable is **present and non-empty**, whatever its value — `NO_COLOR=1`, `NO_COLOR=x`, and `NO_COLOR=false` all disable it, and only absent or empty leaves it on.

## Managed nodes, join links and leave

`up` runs one long-lived node per profile in the foreground, and `down`
drains and stops exactly that node. `node status` reports it, verified
through its lifetime lock and authenticated control endpoint. The mesh PSK
is generated and kept on first start, or supplied with `--psk-from
file:<path>` or `stdin`, never on the command line.

`up --join <token> --yes` redeems a private mesh's link and runs, and the same
command runs again later without redeeming anything.

With `up --enroll` the node hands out `netmesh-join_` links (bearer secrets
unless bound with `--for`). A clean device runs `join <token>` and then
`up`. It attaches direct first and falls back to a relay started with
`relay serve`. Once attached through the relay, it moves to the direct
path by itself when that path starts answering. The relay serves UDP and
TCP on one port. A node whose UDP to the relay gets no answer falls back to
a plain TCP tunnel on that port, reported as `relay_transport: tcp` and
`attach_path: relay_tcp`. Binding the relay on 443 covers networks that
allow only that port. The tunnel is not designed to traverse proxies.

| Command | What it does |
|---|---|
| `invite create [--subnet <path>] [--org <org>] [--channel <name> --channel-rights <rights>]` | One link carrying mesh membership plus each named relation, each authorized on its own. |
| `invite inspect / status / revoke / approve / deny` | Offline inspection; the ledger view; operator decisions for `--require-approval` links. |
| `join <token>` / `leave` | Redeem and install a link; leave the whole mesh (local and durable, not revocation). |
| `subnet invite / join / leave / remove / members` | Standalone subnet links; leave one relation; remove one subject (per-verifier attestations); issued vs observed members. |
| `org invite / approve / join / leave / remove / members` | Org links (always approved with the offline org root); leave; remove one member; member standing. |
| `channel issue-grant` | Offline: the channel root delegates publish/subscribe on one channel to the enrolling node (`up --channel-grant`). |
| `channel invite / join` | Standalone channel links for a device already on the mesh (one active credential per channel; a rejoin takes a fresh link). |
| `channel serve / status / publish / leave` | Gate a channel on the running node; credential state, subscribe ACK and publish readiness; one publish through the node's own gate; leave the channel relation. |
| `wrap --joined <dir>` / `mcp serve --joined <dir>` | Run a provider or consumer as the enrolled device. `up` must be stopped. An explicit `--node-addr/--node-pubkey/--node-id` names the peer. A device that belongs to an organization connects to its members only; `--partner-org <ORG_HEX>` (repeatable) adds a partner's, `--accept-non-members` lifts that. |

Every root stays offline:
- `subnet issue-issuer` and `channel issue-grant` delegate bounded issuance
  to the node;
- `org approve` signs memberships;
- `subnet remove` and `org remove` sign floors.

What the reports mean:
- Admission, subscription and publish are reported from the live session
  and the node's own gate, not implied by holding credentials. The node
  re-establishes admission and subscription after every reconnect.
- Removal is reported per named node from its own signed attestation.
- Leaving is recorded first and survives restart. It is not revocation.

The runnable three-participant
[enrollment journey](https://github.com/ai-2070/net/blob/master/net/crates/net/cli/tests/fixtures/enrollment/README.md)
lists every command in order. It is one machine on loopback, not off-host or
NAT evidence.

### The node state directory and `up` flags

Each profile has one state directory (`--state-dir`, default
`<platform data dir>/net-mesh/nodes/<profile>`) holding the node identity
seed, the mesh PSK, the lifetime lock and the control endpoint. Every
command that talks to a running node names it with `--state-dir` — `invite
*`, `channel serve/status/publish/leave`, `subnet join/leave/activate`,
`org join/leave/members`, and `node status` — as given to `up`.

Beyond `--psk-from`, `up` takes `--bind <IP:PORT>` (mesh bind; defaults to
the profile `bind`, else `0.0.0.0:0`) and `--identity <PATH>` (defaults to
the profile identity, else one generated and kept in the state directory).
With `--enroll` it also takes `--public-addr <HOST:PORT>` (the address
signed into tokens by default), `--issuer-identity <PATH>`, `--ledger
<DIR>`, `--no-port-mapping`, `--domain-name <NAME>`, `--relay <HOST:PORT>`
or `--no-relay`, repeatable `--channel-grant <PATH>`, and the subnet issuer
pair `--subnet-issuer-grant <PATH>` / `--subnet-issuer-key <PATH>`.
`--subnet-leaf-ttl` (default `24h`) and `--subnet-generation` tune the
delegated subnet credentials.

Repeatable `--require-fresh-revocations <ORG_HEX>=<DURATION>` makes the node,
as a provider, refuse callers acting for that org unless it holds signed
revocation material from the org issued within the duration (see `org
heartbeat`). Without it, such callers are admitted even when none of their
org's revocations have reached the node; that is counted and logged once per
org.

`net-mesh enrollment init --issuer-identity <PATH> [--ledger <DIR>]
[--state-dir <DIR>]` prepares an enrollment ledger offline (the ledger
directory must not exist yet), before the first `up --enroll` uses it.

## `net-mesh aggregator ls`

```sh
net-mesh aggregator ls --profile prod --inspect-target --output json
net-mesh aggregator ls --profile prod --output json
net-mesh aggregator ls --profile prod --local --output json
```

`--inspect-target` reports the same resolved target and bind normal execution consumes, without connecting, starting a supervisor/child process, creating output, or generating an identity. Output includes mode, peer address/node ID, public fingerprints (not raw keys), identity availability, bind, field provenance, ignored profile defaults, and `authorization: "not_checked"`. It reads configured files but creates no store or identity. Available on aggregator `ls/query/spawn/scale`, transfer receive/admin, live typegen, `wrap`, `mcp serve`, and feature-gated anchor `ls/stats`; destinations and provider IDs are included where applicable. `mcp serve --inspect-target` emits ordinary one-shot output and exits without starting the MCP protocol. Hosted services report an unavailable identity if none is configured, but still require it to execute.

Flags override corresponding profile fields. A complete profile tuple selects remote list RPC without `--remote`; partial tuples fail. `--local` may override profile remote defaults and explicitly reports that they were ignored. It cannot be combined with explicit remote targeting or binding. Connection failure does not produce a local snapshot.

`--bind <IP:PORT>` overrides profile `bind` on these remote clients. Existing defaults are unchanged: `127.0.0.1:0` for short-lived clients, `0.0.0.0:0` for `wrap`/`mcp serve`. Loopback-to-non-loopback attachment is rejected early; explicitly select a reachable local interface or wildcard (`0.0.0.0:0` for IPv4, `[::]:0` for IPv6). Bind and peer address families must agree. This does not alter admission policy or guarantee firewall/NAT reachability. The automated non-loopback witness uses two participants on one runner, not two computers.

Other inspection support is described below. Commands not listed here do not yet support this surface.

Every dispatched command now validates explicit `--config` / `--profile` selections before work, including offline admin previews and selections from `NET_MESH_CONFIG` / `NET_MESH_PROFILE`. Missing files, unknown profiles, parse failures and permission failures are errors; flags override environment selections. Remove obsolete selectors rather than relying on them being ignored. Commands that do not use configuration still do not load an implicit default just to execute; profile-backed commands allow its absence. Parser-only help/version flags bypass dispatch.

## Inspect local stores and saved typegen input

```sh
net-mesh netdb tasks ls --store ./state --inspect-target --output json
net-mesh netdb restore --store ./state --from ./backup.bin --clear --inspect-target
net-mesh typegen generate --language ts --from-snapshot ./tools.json \
  --out ./generated --inspect-target
```

All NetDB verbs support `--inspect-target`. The result identifies `mode: persistent_store`, the resolved store (`--store` > profile `netdb` > data-directory default), and snapshot source/destination where applicable. Normal dispatch uses the inspected store selection. Saved typegen reports `mode: offline`, source and destination, and rejects explicit remote target/bind flags.

These local operations report unused remote defaults, `identity.state: unused`, null remote target/bind, and `authorization: not_checked`. Inspection reads profile configuration but neither signing identities nor artifact payloads. It does not open, create or clear stores, so nonexistent inputs and outputs can be inspected safely. It is not snapshot/restore preflight, content validation, or a writability guarantee; normal execution retains those checks.

Forwarding policy (`enable/disable/allow/rm/audit`) and MCP pins (`approve/reject/list`) also support inspection. Store selection remains their own per-user default or explicit `--store`/`--pin-store`, not profile `netdb`. Inspection does not load store contents, create locks or modify policy/consent. Keychain-backed `forwarding set-value` does not support it.

Transfer `send-blob/send-dir --inspect-target` reports the source and optional staging store without reading files/stdin, walking directories or creating a store. With `--store` the mode is `persistent_store`; without it, `offline`. For `send-blob -`, source provenance is `stdin`. Staging is not publication or hosting. These inspection paths do not validate mutation arguments or approve authority.

`node adopt --inspect-target` reports certificate/floors paths, the explicit/default authority directory, its three filenames and the public node fingerprint. `--identity` uses the normal identity-file gate, but identifies the adoption subject rather than a signer. Inspection checks skew/entity selection without reading certificate/floors payloads, opening authority state or installing ownership. It does not validate certificates, directory permissions or authorization.

All five `org` verbs support `--inspect-target`. Keygen reports its explicit destination or an unresolved `org-<generated-org-id-prefix>.toml` filename pattern without generating a key. Issuance/grant commands load the explicit org key through the normal permission/parse gate and report the signer fingerprint and destination; discovery grants include `audience_destination` without minting a secret. Profile identity/remote defaults are unused. Grant `--force` refusal and discovery/audience-output pairing still apply. This does not validate all policy, TTL, path aliases or output permissions, or authorize issuance; execution retains its publication safeguards.

Subnet `keygen`, `issue-direct`, `issue-issuer`, `issue-delegated`, all four `issue-control-fact` subcommands and artifact `inspect` accept `--inspect-target`. Keygen reports an explicit destination or unresolved filename pattern without generating a key. Issuance loads the actual root/issuer key through the normal permission/parse gate, reporting its public fingerprint and output path; delegated issuance reports `issuer_grant_source` without reading it. Artifact inspection reports the source path without decoding the artifact. Profile identity/remote defaults are unused. This does not establish signing authority, valid delegation, policy, TTL, path-alias safety or output permissions; execution retains those checks.

`anchor credential mint/inspect --inspect-target` reports offline selection without reading PSK or credential payloads. Mint loads the explicit issuer through the normal identity-file gate and reports its fingerprint, optional output file and PSK source kind/path, never a PSK value. `credential_stdout_on_execution: true` warns that normal mint prints the secret credential even with `--out`; inspection does not mint or print one. Credential inspect reports file or inline provenance without inline contents. Profile identity/remote defaults are unused. Content, TTL, URL, trust-domain and output-permission validation remain execution checks.

Capability `show/query/nodes`, subnet `show/ls/tree` and gateway `stats/exports` accept `--local --inspect-target`. They report temporary-supervisor mode, `supervisor_node_id` and identity selection (`--identity` > profile), without starting a supervisor. Configured keys use the normal loader; an ephemeral identity is reported unavailable rather than generated. The profile endpoint is validated; remote target/bind defaults are ignored and disclosed. `--local` remains mandatory. This inspects context selection, not deployment state, query results or authority.

Snapshot get/status, audit recent/stream, log/failures tail, peer/daemon/channel reads, aggregator inspect and admin/ICE operations also support `--local --inspect-target`. Inspection exits before streaming, simulation, prompts or commits. Admin/ICE report that execution requires a configured identity; inspection does not generate one. Their `--inspect-target` and `--dry-run` flags conflict. All temporary context reports include `identity_required` and `supervisor_node_id`, including local aggregator listing.

In a `keychain` build, `forwarding set-value <ref> --inspect-target` reports the validated account name, default keychain service and stdin source without reading a value or accessing the OS store. It does not establish backend availability or persistence. Builds without that feature reject this inspection flag. Inspection is command-specific, not global.

## Inspect identity and announcement artifacts

Identity `generate/show/fingerprint/revoke` supports `--inspect-target`. Generate reports an unavailable identity and the explicit output path, or a `destination_pattern` containing `<generated-operator-id>` when the filename depends on the not-yet-generated identity. The pattern is not a concrete writable destination. Show/fingerprint report the source path without reading the file or computing a subject fingerprint. Revoke reports the actual explicit/default revocation store and a public issuer fingerprint without opening the store or raising floors; inspection does not establish enforcement or propagation.

`cap announce --inspect-target` loads the explicit signing key through the normal permission/parse gate, reports its public fingerprint and the file/stdout destination, and exits before signing or writing an announcement. It does not use profile identity or remote defaults. An incompatible `--node-id` is refused before either inspection or signing. Other tag/policy validation remains part of execution; target inspection is not publication or authority approval. Ordinary output formats and overwrite/revocation safeguards are unchanged.

## Admit browsers for your games

`anchor serve --game <id>` turns a standalone anchor into one browser players can join: it serves enrollment and issues an **anonymous credential per visitor** at `POST <url>/credential` with the body `{"game": "<id>"}`. The reply is `{credentialB64, bootstrapUrl, game}` — what `@net-mesh/browser`'s `connect()` takes, together with `rememberedIdentity()` so a returning player is the same node; `requestCredential({ anchorUrl, game })` makes the request for a page. The anchor verbs need a CLI built with the anchor feature. From 0.38 every GitHub release carries one prebuilt, `net-mesh-anchor-v<version>-x86_64-unknown-linux-gnu.tar.gz` and `net-mesh-anchor-v<version>-x86_64-pc-windows-msvc.zip`, beside the regular `net-cli-v…` archives. The binary inside is still `net-mesh`. Other platforms build it from source: `cargo install net-cli --features rtc-bootstrap`.

```sh
net-mesh anchor serve --psk-file psk.hex --url https://anchor.example.com \
  --tls-cert cert.pem --tls-key key.pem --allow-origin https://game.example.com \
  --issuer-identity issuer.json --game my-game --game other-game:120
```

- **One anchor, several games.** Repeat `--game`. Each game has its own enrollment root, derived from the `--issuer-identity` key, so every instance started with the same key file admits the same visitors, and a visitor's grant says which game admitted it. Ids are lowercase letters, digits, `.`, `-` and `_`.
- **Limits.** Issuance is capped per game (`--game ID:N`, default 600 credentials a minute) and per source IP (`--credentials-per-minute`, default 30). Refusals are typed: `unknown_game` (404), `rate_limited` (429), `malformed_request` (400).
- **Counters.** `--game-stats-secs N` prints every game's credentials issued and refused and enrollments admitted and refused as a JSON line every N seconds. The start report lists `games` and the `credential_endpoint`.
- **How full it is.** The same line carries `rtc`: `sessions` held out of `max_sessions` (`--rtc-max-peers`), and `provisional` out of `max_provisional`. A full anchor refuses a new page's offer as `at_capacity` (503) with the count in the message. An offer the RTC driver refuses for any other reason is `offer_refused`, and its message names that reason.
- **What a credential is.** Its invite binds to the first browser identity that enrolls with it; that identity may reconnect with it for 12 hours (a reload with `rememberedIdentity()`, a promoted leader tab), and any other is refused. One credential is one player.
- **Proved end to end** by `examples/anchor-acceptance`: two real browsers join a lobby through this command.
- **Games are kept apart.** The anchor records which game admitted each browser session. It never floods or replays one game's announcements to another game's players, and refuses relayed traffic between them, so a player cannot list, discover or reach another game's lobbies. Native peers (other anchors, dedicated hosts) belong to no game and meet every game.

`--credential-issuer` becomes optional with `--issuer-identity` (it is that key's public half); given both, they must agree. `--game` requires `--issuer-identity`.

### A public anchor: open games

`--open-games <state-file>` lets **any game on any site** use the anchor, with no `--game` and no `--allow-origin` for it. A page calls `requestCredential({ anchorUrl, game })` with a game id of its choosing and gets a credential, the same as for a registered game.

NET runs one at `https://anchor.ai2070.net`, which any page may use. Run your own for capacity, for a region closer to your players, or to control the relay.

```sh
net-mesh anchor serve --psk-file psk.hex --url https://anchor.example.com \
  --issuer-identity issuer.json --open-games /var/lib/net-anchor/open-games.txt \
  --rtc-bind 0.0.0.0:7101 --rtc-public-addr 203.0.113.7:7101
```

- **Each site gets its own games.** An open game is keyed on the page's `Origin` **and** the game id. Two sites that both call their game `chess` get two separate games: separate roots and separate lobbies, and neither can list, discover or reach the other's. Browsers send `Origin` truthfully. A native client can claim any origin, but all it gets is what a visitor to that site already gets: an anonymous credential.
- **Registered games stay yours.** `--game` and `--allow-origin` still work beside open games. A listed origin asking for a registered game gets that game. Any other origin naming it gets its own open game of the same name, never the registered one.
- **Any origin may call the endpoints.** CORS echoes the caller's origin. It is never `*` and never allows credentials. Nothing on the anchor carries ambient authority (no cookies, no HTTP authentication), so a page can only spend a credential it fetched itself. The trickle socket still requires an `Origin` and the attempt token.
- **Limits.**
  - `--open-games-max` sets how many open games are held at once (default 8192). Past it, a new game is refused `rate_limited` until one has had no credential issued for the invite lifetime (12 hours). A game still in use is never evicted.
  - `--open-games-per-minute` caps credentials across all open games together (default 9000), so inventing game names cannot multiply the budget. Each open game also has the per-game ceiling of 600.
  - By default one game may use every session the anchor holds (`--rtc-max-peers`). `--open-game-max-players` caps the players one open game may have connected at once, across all its lobbies and matches, to keep room for other games on a shared anchor. A visitor over the cap is refused at enrollment and may retry.
  - The per-source-IP ceiling (`--credentials-per-minute`) applies as always.
- **The state file** lists the open games held, one `<origin> <game>` per line. It lets a restarted anchor still admit a page that reconnects with a credential issued before the restart. Without it, such pages must fetch a new credential. Game roots are derived from `--issuer-identity`, not stored, so the file holds no secrets.
- **Counters.** With `--game-stats-secs`, every game line carries its `origin` when it is an open game, and the line gains `open_games` (games held, capacity, state-file write errors). The start report shows `open_games: true`.
- **Relay cost.** A public anchor relays for players whose networks cannot connect directly, and that bandwidth is yours. `--rtc-max-peers` (browser sessions held at once, default 1024; size it to the host) and, if set, the per-game player cap bound how many players it serves. They do not bound bytes, so watch the host's traffic.

### A local anchor for development

A dev script can start an anchor beside the page, so a game runs without the public one. Everything is local; the certificate comes from [mkcert](https://github.com/FiloSottile/mkcert) so the browser trusts it (`mkcert -install` once, then `mkcert -cert-file cert.pem -key-file key.pem localhost 127.0.0.1`):

```sh
net-mesh --output ndjson anchor serve \
  --bind 127.0.0.1:0 --psk-file psk.hex \
  --listen 127.0.0.1:8444 --url https://localhost:8444 \
  --rtc-bind 127.0.0.1:0 \
  --tls-cert cert.pem --tls-key key.pem \
  --issuer-identity issuer.json --insecure-permissions \
  --game my-game \
  --allow-origin https://localhost:8443 --allow-origin http://localhost:8443
```

- **`psk.hex`** is 32 random bytes as hex, and `issuer.json` comes from `net-mesh identity generate --out issuer.json`. Keep both out of version control.
- **`--insecure-permissions`** accepts key files with loose permissions, as a checked-out dev folder often has. Never use it on a real anchor.
- **Ready** is the NDJSON line carrying `credential_endpoint`. Open the page after it.
- **`--allow-origin` is matched exactly**, scheme and port included: list the origin the page is actually served from (the example allows the page on port 8443 over either scheme).
- **Secure context.** Browsers treat `localhost` as one, so on one machine the page itself may be plain HTTP. Across a LAN, serve the page over HTTPS too, and move the anchor's `--listen` and `--rtc-bind` from `127.0.0.1` to the LAN address (leave `--bind`, the native mesh socket, on loopback: browsers never use it) and add `--rtc-stun-bind <lan-ip>:0`: a browser with no camera or microphone permission lists no interfaces, so it needs a STUN endpoint to gather a candidate other players can reach (the RTC socket does not serve one). The certificate must then name that address, since `--url` and the page's origin use it: `mkcert -cert-file cert.pem -key-file key.pem localhost 127.0.0.1 <lan-host-or-ip>`. Use the LAN address in `--url` and `--allow-origin`, and have every machine trust your mkcert CA.
- **Pointing the page at it.** Read the anchor URL from the page's query string (`?anchor=https://localhost:8444`), falling back to the public anchor.

## Serve IPv4 and IPv6 players

A browser pairs only with the address families its network routes, so an anchor with one IPv4 RTC socket cannot reach a player on an IPv6-only network. Give it one in each family:

```sh
net-mesh anchor serve --psk-file psk.hex --url https://anchor.example.com \
  --acme-directory https://acme-v02.api.letsencrypt.org/directory \
  --acme-email you@example.com \
  --listen 0.0.0.0:443 --listen '[::]:443' \
  --acme-challenge-addr 0.0.0.0:80 --acme-challenge-addr '[::]:80' \
  --rtc-bind 0.0.0.0:7101 --rtc-bind '[::]:7101' \
  --rtc-public-addr 203.0.113.7:7101 --rtc-public-addr '[2001:db8::7]:7101' \
  --rtc-stun-bind 0.0.0.0:3478 --rtc-stun-bind '[::]:3478' \
  --rtc-stun-public-addr 203.0.113.7:3478 \
  --rtc-stun-public-addr '[2001:db8::7]:3478' \
  --allow-origin https://game.example.com --issuer-identity issuer.json --game my-game
```

- **`--rtc-bind` / `--rtc-public-addr`** take at most one address per family. An IPv4 and an IPv6 bind make a dual-stack anchor: every session offers a host candidate per family, and ICE picks the one that works. Each public address advertises the socket of its own family, whatever the flag order. One bind of either family is the single-socket anchor it always was. The IPv6 socket is bound IPv6-only, so it shares a port number with the IPv4 one.
- **`--rtc-stun-bind` / `--rtc-stun-public-addr`** also take one address per family, and a dual-stack anchor needs both. A browser with no camera or microphone permission (every data-only game) does not list its interfaces: its only usable candidate on a network is the server-reflexive one a STUN server **of that family** reports. Without an IPv6 STUN endpoint, an IPv6-only Chromium player gathers nothing and never sends a check. The anchor then lists every STUN endpoint as `stun_addrs`, and the browser SDK's default ICE servers use them all.
- **Firefox on an IPv6-only network with no IPv4 route is not supported.** Without a media permission Firefox looks for its default local address over IPv4 only, so on such a network it gathers nothing and the connect fails `ice-timeout`, never `udp-blocked`. Mobile IPv6-only networks are 464XLAT and give the device an IPv4 route, and there Firefox connects. Chromium works on both. Both cases are tested in the network simulator.
- **`--listen`** is repeatable. Every listener serves one state, so the rate limits are one budget whichever family a request arrives on, and a signalling socket may use a different family than the offer that started it.
- **`--acme-challenge-addr`** is repeatable. An ACME directory validates over IPv6 once the name has an `AAAA` record, so an anchor that publishes one needs an IPv6 challenge listener too, or issuance and renewal fail.
- **Publish both addresses in DNS** (`A` and `AAAA`) and both `--rtc-public-addr`s. `GET /rtc/anchor` and the start report then list every published endpoint as `rtc_addrs`; a single-stack anchor's output is unchanged. Browsers probe every endpoint before calling a failure `udp-blocked` ([Errors](/docs/sdk/browser/errors)).
- **Rate limits by /64.** An IPv6 client is charged by its /64 prefix, since one subscriber can rotate through a whole /64; IPv4 is charged per address. The limiter holds a bounded number of sources: past it a new source is refused, never an existing limit erased. The per-visitor budget (one per address and credential) holds at most 32 visitors per source; a visitor it has no room for is admitted on the per-address limit alone rather than refused. `anchor stats` reports `bootstrap_rate_limited`, `bootstrap_rate_table_full` and `bootstrap_visitor_budget_degraded`.
- **Until an anchor is dual-stack, do not publish an `AAAA` record for it.** HTTPS would then work over IPv6 while ICE still targets IPv4 only, which helps no one and opens the listener to IPv6 clients.

### Hosting notes

- **A plain VM** (a DigitalOcean Droplet, an EC2 instance) serves both families once IPv6 is enabled on its interface. Use the VM's own addresses; on DigitalOcean a Reserved IP's outbound traffic leaves from the Droplet's own address, which breaks UDP replies.
- **Fly.io's UDP service is IPv4-only**, so an anchor there cannot serve IPv6-only players whatever the flags. Its TCP passthrough also hides the client's address from the anchor (every request appears to come from Fly's proxy), which collapses the per-source limits into one; raise `--credentials-per-minute` and `--offers-per-minute` and rely on the per-game ceiling there.
- **Platforms without UDP** (DigitalOcean App Platform and similar) cannot run an anchor at all.

## Inspect standalone anchor serving

With `rtc-bootstrap`, add `--inspect-target` to an otherwise configured `anchor serve` invocation. It reports mesh/HTTPS/RTC/STUN bind selections (a dual-stack anchor's extra listeners and IPv6 RTC socket as `listen_additional`, `acme_challenge_bind_additional`, `rtc_bind_v6` and `rtc_public_addr_v6`, omitted when absent), TLS certificate/key paths or ACME cache/challenge settings, and a public credential-issuer fingerprint. No PSK/TLS file is read, socket opened, certificate ordered or identity generated. Profile configuration is read for selection validation/disclosure; profile identity, remote target and bind defaults remain unused by standalone serving.

The same resolved values drive execution. Defaults are mesh `127.0.0.1:0` (loopback: the native socket accepts the PSK every browser credential carries, so it is not reachable unless `--bind` says so), HTTPS `0.0.0.0:8443`, RTC on `0.0.0.0` with an ephemeral port (on the `--bind` IP when one is given), and no second STUN socket. The identity remains ephemeral and is reported unavailable during inspection. Port `0` means runtime allocation, not an observed bound endpoint; null advertised addresses with runtime provenance are unresolved until startup. Inspection is not TLS/content validation, authorization approval or proof of reachability. Malformed listener addresses and a STUN public override without its bind fail before mesh startup.

## `net-mesh transfer`

Seven verbs. Receive and administration commands create a mesh client and require a remote target: `--node-addr <IP:PORT> --node-pubkey <HEX> --node-id <N> --psk-hex <HEX>`, with corresponding profile defaults supported. `--from <NODE>` selects a content holder other than the handshaken target; it is not a relay flag. `--node` names the temporary local supervisor, not the remote provider.

Progress appears on stderr only for human output with an interactive stderr; `--quiet` suppresses it. Sized blob fetches use a byte bar, unknown-size fetches and directory fetches use a spinner. Use global `--output json` for structured results.

### `recv-blob`

Fetch verified chunks into a file:

```sh
net-mesh transfer recv-blob --blob-ref <REF> --out <PATH> [--from <NODE>] [REMOTE FLAGS]
```

Writes go to a fresh, exclusively created `<PATH>.partial.<nonce>`, then flush/close and rename to the final path, so concurrent receives to one path never share a staging file. A failed fetch leaves the previous final file untouched and may leave the partial file for inspection. Local I/O failures and SDK failures need not have the same exit code.

### `send-blob`

Compute a reference, optionally staging bytes in a local persistent store:

```sh
net-mesh transfer send-blob <PATH> [--store <DIR>]
```

Use `-` for stdin. Without `--store`, no content is persisted. With it, chunks are written locally as they are hashed. The process exits: it neither pushes to a peer nor keeps a holder serving that directory. Another running holder is required for remote retrieval.

In JSON mode stdout is one object containing `blob_ref`, `size`, `chunks`, and optional `staged_to` metadata, not a bare reference followed by another JSON line. `hash` is present **only for single-chunk content** — a chunked blob omits it — so extract `blob_ref` with a JSON parser rather than keying on `hash`.

### `recv-dir`

Materialize a directory from its manifest:

```sh
net-mesh transfer recv-dir --remote-ref <REF> --out <PATH> [--from <NODE>] \
                           [--concurrency <N>] [REMOTE FLAGS]
```

The SDK builds a temporary directory and renames it into place on success. `--concurrency 0` selects the SDK default. There is no `--dest` or `--inflight-budget-bytes` CLI option.

### `send-dir`

Compute a manifest reference, optionally staging the manifest and content locally:

```sh
net-mesh transfer send-dir <PATH> [--store <DIR>]
```

This is local preparation, not publication or hosting. There is no `--exclude` option. JSON output contains `remote_ref`, `manifest_size`, and optional `staged_to`.

### `ls`

List the remote target's requester-side pending fetches, not transfers it is serving or a completed-transfer history:

```sh
net-mesh transfer ls --output json [REMOTE FLAGS]
```

### `status`

Inspect a requester-side transfer on the target:

```sh
net-mesh transfer status <TRANSFER-ID> [REMOTE FLAGS]
```

An unknown ID reports `found: false` with exit 0. Do not assume throughput/history fields.

### `cancel`

Request cancellation on the target:

```sh
net-mesh transfer cancel <TRANSFER-ID> [REMOTE FLAGS]
```

The response reports whether cancellation occurred. `cancelled: false` is a successful query outcome, not an error exit; this command does not promise retention in a transfer history.

## `net-mesh typegen`

Code generation from live-discovered tool descriptors or a saved snapshot. Live acquisition fetches missing input schemas from the exact advertising provider via `tool.metadata.fetch`; it also fetches missing output schemas when that provider advertises the metadata service. Output schemas remain optional. Returned ID/version/tags and already-inline schemas must agree with the advertisement. Conflicting selected advertisements fail; identical replicas choose the lowest node ID without fallback or CLI retry. Missing/unusable input or failed hydration rejects the operation before writing output. Offline generation retains its legacy warning-and-skip behavior for incomplete or unsupported snapshots.

The remaining explicit `--timeout` budget covers all metadata fetches, not a new budget per tool. Without that flag, post-attachment acquisition has a single 30-second limit (discovery still at most five seconds); SDK RPC limits also apply. Snapshot v1 is unchanged. A response may have up to 4 MiB; roughly 22 KB live contracts and subsequent offline regeneration are tested. Incomplete responses never become successful metadata. Over-limit responses return an explicit RPC size error; the handler may have completed, and the CLI does not retry. Final file publication is outside cancellation and is not crash-atomic.

### `generate`

Generate bindings for one or more discovered tools.

```
net-mesh typegen generate --language <LANG> [--out <PATH>] [SELECTOR]
```

| Argument | Description |
|---|---|
| `--language <LANG>` | Output language: `ts` or `python` |
| `--out <PATH>` | Output directory (default `./generated`) |
| `--tag <TAG>` | Repeatable — include a tool if *any* of its tags match (e.g. `--tag weather --tag location`) |
| `--tool <TOOL_ID>` | Repeatable — include a tool by exact id (e.g. `--tool acme/web-search`) |
| `--service <SERVICE>` | Repeatable — include a described nRPC service by exact name |
| `--all-services` | Include every described nRPC service |
| `--all-tools` | Include every tool as well, when services are selected and no `--tag` / `--tool` is given |
| `--from-snapshot <PATH>` | Regenerate from a saved snapshot instead of querying the mesh |
| `--node <ID>` | Local supervisor node label, not remote provider selection |

Selectors match ANY within tags and ANY within tool IDs, but both groups must match when both are supplied. With neither, all observed descriptors are selected, subject to supported schemas. Live discovery takes remote-attach flags (`--node-addr`, `--node-pubkey`, `--node-id`, `--psk-hex`), each defaultable in the profile; `--from-snapshot` needs none. Live discovery waits up to five seconds for every explicit tool ID to pass both filters; missing IDs exit 7 before writing snapshot/generated output. Without explicit IDs it observes the full five-second window, not a complete mesh inventory. The remaining global `--timeout` budget can shorten, but not extend, that observation. Offline snapshot filtering remains a subset operation.

Output is one module per tool. The tool's JSON Schema lowers to TypeScript interfaces (for `ts`) or Pydantic v2 models (for `python`); each module also exports:

- A typed call helper: `callAcmeWebSearch(mesh, request)` for TS, `call_acme_web_search(mesh, request)` for Python.
- A `…Meta` constant carrying the descriptor metadata: tool id, version, description, streaming flag, stateless flag, estimated time, tags. TypeScript only — generated Python exports no `…Meta` constant (its per-tool `__init__.py` exports the models, `call_*`, `TOOL_ID`, `VERSION`); its metadata surface is the package's `_meta.json`.

TypeScript output includes per-tool `.ts` modules, an index, and `meta.json`; its call helpers use a structural client interface, without importing a runtime SDK package. Python output includes models, `.pyi` stubs, call helpers, package initializers, and `_meta.json`; models require Pydantic v2 and helpers accept a structural client protocol.

#### Described nRPC services

A service is *described* when its provider announced a request or response schema for it ([Describing a service](/docs/guides/nrpc#describing-a-service)). `typegen` can generate from those too. Services are opt-in:

- With no service flag a run selects tools only, and writes exactly what it wrote before services existed.
- `--service` and `--all-services` select services. Given without `--tag` or `--tool`, they select the services alone; add `--all-tools` to generate every tool beside them.
- One name selected as both a tool and a service is refused, because the two would export the same names.

A service module goes under `services/` in TypeScript and is a package like a tool's in Python. It holds the request and response types, what the provider declared, and call helpers:

| | TypeScript | Python |
|---|---|---|
| Declared values | `…Meta` const: `service`, `contract`, `codec`, `schemaFingerprint` | `SERVICE`, `CONTRACT`, `CODEC`, `SCHEMA_FINGERPRINT` |
| Call helper | `callAcmeSummarize(rpc, request)` | `call_acme_summarize(rpc, request)` and `call_acme_summarize_async(rpc, request)` |
| Client it accepts | any object with `callService(service, request)` | any object with `call_service(service, request)`, blocking or awaitable |

Four things differ from a tool:

- **The request schema is optional.** A provider may describe only what it returns; the request type is then `unknown` (`Any` in Python).
- **Only JSON services get a helper.** For a service that declares another codec the types are generated and the helper is not, since the schemas describe the JSON form of the bodies.
- **The call shape is not announced.** A description does not say whether a service is unary or streaming, so the helper is the unary call. For a streaming service the response type is the type of one item; pass it to your binding's streaming call.
- **The types are the provider's claim.** Nothing on the mesh checks a call against a description. The Python helpers validate the reply into the generated model; the TypeScript helper casts.

Live discovery reads descriptions from the capability index and makes no call to the provider. It waits up to five seconds for every named service to be described and complete; a missing one exits 7 before writing output. `--all-services` observes the full five-second window. Providers that describe one service differently (another contract, another schema) fail the run instead of being merged or picked from. A named service that declares no schema is refused; under `--all-services` it is skipped with a warning.

### `snapshot`

Capture the current matching descriptor set into a versioned snapshot file.

```
net-mesh typegen snapshot --out <PATH> [SELECTOR]
```

Selectors (`--tag`, `--tool`, `--service`, `--all-services`, `--all-tools`) match `generate`. Captured services are stored under a `services` key with their contract, codec, schemas and fingerprint; the key is absent from a snapshot that captured none, so snapshot v1 is unchanged and older snapshots still read. The snapshot is a JSON file with a `format_version`, a `captured_at` timestamp, the `source_query` (which selectors were used), and the captured `descriptors`. Snapshots are stable across substrate releases within the same `format_version`.

### `diff`

Show what changed between two snapshots.

```
net-mesh typegen diff --from <PATH> --to <PATH> [--exit-code]
```

Output lists added tools, removed tools, version bumps, and schema deltas (added/removed/changed fields on requests and responses), with `[BREAKING]` markers. By default the command exits `0`; pass `--exit-code` to exit `14` when any BREAKING change is detected (for gating CI). The structured report is available under `--output json` / `yaml`.

Described services in the two snapshots are compared the same way, by service name: added, removed, and changed. A change of **contract** is reported and is not itself BREAKING; what breaks a caller is found in the schema deltas. A change of **codec** is BREAKING, and so is a service that is no longer described. When neither snapshot holds a service, the report is what it was before services existed.

## `net-mesh org`

Offline authoring of organization capability-auth credentials against an org root key, plus the link, removal and standing verbs. The authoring ceremonies — `keygen`, `issue-cert`, `issue-floors`, `grant-dispatcher`, `grant-capability`, `audience-keygen`, `sign-forward-roster` — need no live node and do not connect to the mesh. The link/standing verbs — `approve`, `invite`, `join`, `remove`, `leave`, `members`, `kill-forward` — talk to a running node through its control endpoint (`--state-dir`). The conceptual model is in [Organizations](/docs/concepts/organizations); the end-to-end flow is in [Private capabilities](/docs/guides/private-capabilities).

### `keygen`

Generate a fresh org root keypair. This is the key everything else is signed with; it belongs offline, never on a node.

```
net-mesh org keygen [--out <PATH>] [--note <TEXT>] [--force]
```

Defaults to `$XDG_CONFIG_HOME/net-mesh/orgs/org-<id>.toml`. If the platform config directory cannot be resolved the command **refuses** rather than falling back to the working directory — this file holds a private key, and silently writing it wherever the operator happened to be standing (a git checkout, a CI workspace) is the failure mode worth an error message.

### `issue-cert`

Issue a membership certificate: "this node belongs to this org."

```
net-mesh org issue-cert --org-key <PATH> --member <HEX> --out <PATH>
                        [--generation <N>] [--ttl-secs <N>] [--force]
```

`--member` is a 32-byte ed25519 public key as 64 hex chars (a leading `0x` is accepted). TTL defaults to the recommended ~1 year and is hard-capped at 2 years — rejected at issue *and* at every verifier. `--generation` stamps a revocation generation into the certificate; issue at a generation at or above the org's current floor for that member.

### `issue-floors`

Issue a signed revocation-floor bundle. Every certificate issued to a listed member below its floor generation is revoked.

```
net-mesh org issue-floors --org-key <PATH> --floor <MEMBER=GEN> [--floor …] --out <PATH>
```

`--floor` is repeatable and required. Nodes merge bundles **monotonically**: a lower floor never rolls back a higher one, including across a restart. This is the revocation mechanism — v1 renewal is re-issue plus a raised floor, not extension in place.

### `grant-dispatcher`

Issue a dispatcher grant: "this entity may act **for** this org," over one capability or all of them.

```
net-mesh org grant-dispatcher --org-key <PATH> --dispatcher <HEX> --out <PATH>
                              (--capability <TAG> | --any-capability) [--ttl-secs <N>]
```

Signed by the org the dispatcher acts for. The caller carries it inside the per-call admission proof. Holding one is never invocation authority on its own.

### `grant-capability`

Issue a capability grant: "org A holds these rights on this capability over this target," signed by the *provider* org.

```
net-mesh org grant-capability --org-key <PATH> --grantee-org <HEX> --capability <TAG> --out <PATH>
                              (--invoke | --discover --audience-out <PATH>
                               | --invoke --discover --sense --audience-out <PATH>)
                              (--target-node <HEX> | --target-any-owned-by <HEX>) [--ttl-secs <N>]
```

`--discover` mints a fresh audience secret and **requires** `--audience-out`; only the secret's 32-byte commitment rides inside the signed grant, so the raw discovery key never touches the wire. At least one of `--invoke` or `--discover` is required (the parenthesized group marks it); both may be granted together. `--sense` adds the SENSE right, letting the grantee's org calls be ordered by these providers' live readiness; it requires both `--invoke` and `--discover`.

Both grant commands default to a 7-day TTL, hard-capped at 30 days and rejected at issue and at every verifier.

Three behaviors of these two commands surprise people:

- **`--force` is refused.** Grant artifacts are published no-clobber. The grant and its audience secret are written as a pair and the write is not crash-atomic, and on a case-insensitive filesystem an aliased `--out` (`ORG.TOML` vs `org.toml`) could destroy the org key itself. Write to fresh paths, or remove the old files explicitly. (`keygen`, `issue-cert`, and `issue-floors` do accept `--force`.)
- **On Windows the audience secret's 0600 mode is unenforceable.** The file inherits its parent directory's NTFS DACL, and a loud warning fires unless you pass `--accept-windows-dacl`. Point `--audience-out` at an owner-only parent directory.
- **`--accept-windows-dacl` and `--insecure-permissions` are separate flags on purpose.** The first suppresses a warning about a freshly written *output* secret; the second relaxes a mode check on an *input* you already control, such as an org key checked out of git at 0644. They were one flag once, and operators who added it on Linux carried it to Windows and silently killed the only warning that platform has.

### `audience-keygen`

Mint the org's shared owner audience once — the key every member uses to open (and be found in) the org's private announcements.

```
net-mesh org audience-keygen --org-key <PATH> --out <PATH>
```

Written owner-only and kept with the org root. `org approve --audience` and `node adopt --audience` hand it to members; without it a member's audience stays node-local.

### `invite` / `join` / `approve`

A standalone org link carries org membership only, for a device already on the mesh.

```
net-mesh org invite <ORG> --state-dir <DIR> [--ttl <DURATION>] [--for <ENTITY>] [--out <PATH>]
net-mesh org join <TOKEN> --state-dir <DIR> [--yes]
net-mesh org approve <OFFER-ID> --subject <ENTITY> --org-key <PATH> --state-dir <DIR> \
                    [--generation <N>] [--audience <PATH>] [--ttl-secs <N>]
```

The node that hands out the link must belong to the organization itself (`node adopt` into its `<DIR>/authority`). A device that joined connects to members only, so it would lose any other node.

Org links are **always approval-gated**: until the operator runs `org approve`, the joining device's node keeps asking by itself, and once the membership is signed (with the offline org root) the device adopts it and installs it live. `--generation` re-admits a member after a revocation floor; `--audience` delivers the shared owner audience; `--ttl-secs` sets the certificate lifetime.

### `remove` / `members`

```
net-mesh org remove <MEMBER> --org-key <PATH> --minimum-generation <N> \
                    --verifier <NODE> [--verifier …] [--state-dir <DIR>] [--dry-run]
net-mesh org members <ORG> --state-dir <DIR> \
                    [--verifier <NODE> --org-key <PATH> …]
```

`remove` signs a floor here with the offline org root — every membership certificate of the member below `--minimum-generation` is revoked — and has each named verifier (`self`, or `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`) apply it. Each verifier's own signed attestation is reported, and `complete` holds only when every named verifier persisted the floor; unnamed nodes are never assumed. `members` reports what the node of `--state-dir` issued for the org and each member's standing against its own floors — explicitly not a global roster or a claim about activity.

### `revoke-grant`

```
net-mesh org revoke-grant --org-key <PATH> [--grant <PATH> …] [--dispatcher-grant <PATH> …] \
                          [--verifier <NODE> …] [--out <PATH>] [--state-dir <DIR>] [--dry-run]
```

Withdraws grants this org issued before they expire: capability grants (`--grant`, files from `grant-capability`) and dispatcher grants (`--dispatcher-grant`, files from `grant-dispatcher`). Every named grant must verify and must have been issued by the `--org-key` org; anything else is refused before signing. One grant-revocation bundle is signed here with the org root. `--out` writes it for nodes reached another way, and each `--verifier` applies it and answers with a signed attestation giving every grant's state there (`revoked`, `not_revoked`, or `expired`). A capability grant is enforced by the providers of the org that issued it, so name those providers. At a verifier, new calls under a revoked grant are refused, and a call or stream still running under it is retired immediately. `complete` holds only when every named verifier reports every grant revoked or already expired.

### `sign-forward-roster` / `kill-forward`

A serverless forward hosts an identity for each deployed function. The organization signs which ones it may host, and gets the means to end all of them in the same step.

```
net-mesh org sign-forward-roster --org-key <PATH> --forward <HEX> --serial <N> \
                                 [--deployment <LABEL=ENTITY@GEN> …] \
                                 [--shared <LABEL=ENTITY@GEN>] [--max-certificate <DURATION>] \
                                 [--previous-kill <PATH>] \
                                 --out <PATH> --kill-out <PATH> [--insecure-permissions]
net-mesh org kill-forward --bundle <PATH> --verifier <NODE> [--verifier …] \
                          [--roster <PATH>] [--state-dir <DIR>] [--wait <DURATION>] [--dry-run]
```

At least one `--deployment` or `--shared` is needed. The roster (`--out`) goes to the forward, which starts no identity that is not on it and none whose certificate is valid for longer than `--max-certificate` (30 days unless you say otherwise). The forward refuses a roster with a lower `--serial` than it has seen, so give each new one a higher number: two with the same number are both accepted, in any order. The kill bundle (`--kill-out`) does not go there: keep it where whoever has to act finds it.

An identity that is no longer on the roster is still in every older copy of the forward's state. Name the last bundle with `--previous-kill`, and the new one revokes everybody that it did, too.

`kill-forward` needs no org root key. With `--roster` it first checks that the bundle revokes every identity on that roster, and sends nothing if it does not. Each named node revokes every identity on the roster and reports that with a signed attestation; a node that is not named is never assumed. It is final: an identity comes back only with a certificate of a higher generation. Stopping the forward is not a kill, because a copy of its state directory holds the same keys.

### `heartbeat`

```
net-mesh org heartbeat --org-key <PATH> [--verifier <NODE> …] [--out <PATH>] [--state-dir <DIR>]
```

Proves the org's revocation state current: signs an empty floor bundle (it revokes nothing) and has each `--verifier` take it. A provider started with `up --require-fresh-revocations <ORG>=<AGE>` refuses that org's callers once the newest signed revocation material it holds from the org is older than `<AGE>`. Send a heartbeat to the org's own nodes, whose calls relay it to every provider they reach, or to the providers directly, inside that age.

### `leave`

```
net-mesh org leave --state-dir <DIR>
```

Records the departure durably, then stops the running node; its next `up` runs on the mesh without the org. Local only: the org still accepts the certificate until `org remove`, and leaving is not revocation. Rejoining takes a new link approved with the org root.

## `net-mesh mesh`

Prepare an **open mesh**, one that anybody may join. Its join material is a **mesh descriptor**: the mesh key, the hubs and an expiry, signed by a mesh root key that stays offline. A descriptor is public, so the mesh key in it identifies the network and authenticates nobody. Never put a private mesh's key in one.

### Join and run

```
net-mesh up --mesh <DESCRIPTOR>#<ROOT_HEX>
```

One command joins and runs, and the same one runs again later. `<DESCRIPTOR>` is a file, an `https://` address or the `netmesh-open_` text. The root key is always given with it: a descriptor signed by another root is refused, so whoever serves it is not trusted, and there is nothing to confirm. After the first time the mesh's name is enough (`up --mesh street`), and an address that cannot be reached is not needed: the node uses the descriptor it has.

| Command | What it does |
|---|---|
| `up --mesh <MESH>` | Join if needed, then run a node on it. |
| `join <DESCRIPTOR>#<ROOT_HEX>` | Join and check that a hub answers, without running a node. Reports the node's `origin_hash`, which a provider's `wrap --allow` takes. |
| `wrap <NAME> --mesh <MESH> -- <COMMAND>` | Provide tools on it. Still owner-only unless `--allow` or `--owner-root` widens that, or `--public` opens them to everybody ([what that means](/docs/guides/wrap-mcp-server#open-a-tool-to-strangers)). |
| `mcp serve --mesh <MESH>` | Use what others provide. |
| `node status / down / leave --mesh <NAME>` | The node of that mesh. `leave` needs it stopped, is recorded on this machine only, and `join <NAME> --rejoin` undoes it. |

Each mesh has its own state directory, so its node has its own identity and runs beside your other nodes. `wrap` and `mcp serve` have one each as well; a second `mcp serve` at the same time needs its own `--state-dir`. A state directory never holds both an open and a private mesh.

Everybody on an open mesh can see what a node announces and the address it connects from. Joining gives nobody the right to call your tools; only `wrap --public` does.

A node that loses its hub tries the ones you named with `--via`, then the descriptor's in order, then others that announced themselves, the longest known first. It keeps those in `known-hubs.json` beside its join.

| Flag | What it does |
|---|---|
| `--hub <HOST:PORT>` | Run a hub that others reach at this public address. It carries for everybody and announces itself; nobody has to approve it. Binds that port unless `--bind` says otherwise. Give it at every start |
| `--via <CONTACT>` | Use this hub first, as `open_mesh.contact` in the `ready` line of its `up --hub` gives it. Remembered, so once is enough. `join`, `wrap` and `mcp serve` take it too |

A hub that belongs to an organization also needs `--accept-non-members`, or it serves only its own and partner members.

To list a hub in a descriptor you sign, print its contact first (`hub-contact`, below), then run `up --mesh` there with the same `--state-dir` and a fixed `--bind`. A listed hub needs no `--hub`.

#### With an organization

A node of an organization accepts its own members, and on an open mesh the organization that certifies the hubs, which the descriptor names. Strangers on the same hub get no session with it. Adopt the node after `join`, which prints its `device`:

```
net-mesh join <DESCRIPTOR>#<ROOT_HEX> --state-dir <DIR>
net-mesh node adopt --cert <CERT> --entity <DEVICE> --authority-dir <DIR>/authority --audience <AUDIENCE>
net-mesh up --mesh <MESH> --state-dir <DIR>
```

- `--partner-org <ORG>` adds an organization, such as one that runs a hub of its own. `--no-hub-org` drops the one that certifies the mesh's hubs; the node then needs a hub that `--partner-org` lists. `up`, `wrap` and `mcp serve` take both, each time they start.
- Anyone on the mesh can see which organization the node belongs to. It says so when it starts. Use a private mesh if that must not be known.
- A provider with an organization is out of reach for strangers, so `wrap --public` is refused there unless `--accept-non-members` is given too.
- A hub that belongs to an organization needs `--accept-non-members`, or it turns strangers away.

### A private mesh beside it

```
net-mesh up --mesh <NAME> --private [--enroll | --join <TOKEN>]
```

Runs a private mesh of your own next to the others. It is off unless you ask for it: joining an open mesh never starts one. It has its own key and its own identity, and nothing crosses between the two. Later `up --mesh <NAME>` is enough. `--enroll` lets you invite others, and `--join <TOKEN>` joins somebody else's instead of starting your own.

- It uses no relay unless `--relay` names one. The relay in your profile and any built-in default are ignored, because a relay learns the address of every node that uses it.
- `--identity` is refused and the profile's identity is not used, because an identity seen on both meshes would link them.
- A key that an open mesh known here has published is refused.

Both meshes use this machine's IP address, so somebody who sees traffic to both can still connect them.

`net-mesh node status --all` lists the profile's own node and every other mesh it has here.

### `hub-contact`

```
net-mesh mesh hub-contact --addr <HOST:PORT> [--relay <HOST:PORT>] [--state-dir <DIR>]
```

Prints how others reach this node as a hub, as `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`, with `+relay=HOST:PORT` when it is also on a relay. It creates the node's identity on first use, without a mesh key. Run it while the node is stopped. At least one of `--addr` and `--relay` is required.

### `descriptor sign`

```
net-mesh mesh descriptor sign --root-identity <PATH> (--name <NAME> | --previous <PATH>)
                              --hub <CONTACT>... [--hub-org <ORG_HEX>] [--new-key]
                              [--valid-for <DURATION>] --out <PATH>
```

The root is an identity file from `net-mesh identity generate`. The first descriptor gets a new mesh key and serial 1. With `--previous`, the name, the mesh key and the hub organization are kept and the serial goes up by one; the hubs are always given again. `--new-key` replaces the mesh key, which cuts off every member until it has the new descriptor. `--valid-for` defaults to `365d`. An existing `--out` file is never replaced.

### `descriptor inspect`

```
net-mesh mesh descriptor inspect <FILE | - | TEXT> [--root <ROOT_HEX>]
```

Checks the signature and shows the contents. Anybody can sign a descriptor with a root of their own, so the signature alone does not show that it is the right mesh. `--root` fails unless that root signed it and it has not expired.

## `net-mesh subnet`

`show`, `ls`, and `tree` read a temporary supervisor's topology view. **Starts a temporary supervisor for this command; does not inspect a running node.** The issuance commands below author subnet authority offline: signed credentials and control facts for protected attachment, routing, and export. Signed artifacts use framed **canonical wire bytes**, not a JSON mirror. `inspect` decodes an artifact; it does not verify its signature. The V3 link and membership verbs below (`invite`, `join`, `leave`, `remove`, `members`, `activate`) act on a running node through its control endpoint instead.

### `keygen`

Generate a subnet authority keypair — usable as an authority root or as a delegated issuer. It signs grants, issuer grants, revocation floors, and control facts; it belongs offline.

```
net-mesh subnet keygen [--out <PATH>] [--note <TEXT>] [--force]
```

Defaults to `$XDG_CONFIG_HOME/net-mesh/subnets/subnet-<id>.toml`, written owner-only, and refuses rather than falling back to the working directory when the config directory cannot be resolved. The summary prints the public entity id — never the seed. `--force` replaces a subnet key only; it always refuses to replace a different kind of secret (an org key, an operator identity), however the path is spelled.

### `issue-direct`

Issue one direct credential set: authority root → subject.

```
net-mesh subnet issue-direct --root-key <PATH> --authority <HEX> --subject <HEX>
                             --scope <PATH|global> --rights <attach,route,export>
                             --out <PATH> [--topology-epoch <N>] [--generation <N>]
                             [--not-before <UNIX>] [--ttl-secs <N>] [--force]
```

`--authority` is explicit on purpose: an authority may trust several roots, so the id is never silently derived from the signing key. `--scope global` is the **whole-authority root scope** — it covers every present and future path under the authority, and is never an "unscoped" default. Rights are a comma-separated subset of `attach`, `route`, `export`; anything else is refused. TTL defaults to 7 days, hard-capped at 30 by the core — rejected at issue *and* at every verifier.

### `issue-issuer` and `issue-delegated`

One provisioning hop, structurally: the root signs a bounded issuer grant, and only that issuer signs leaves — there is no depth flag and no second hop.

```
net-mesh subnet issue-issuer   --root-key <PATH> --authority <HEX> --issuer <HEX>
                               --scope <PATH|global> --max-rights <…> --out <PATH> [.]
net-mesh subnet issue-delegated --issuer-grant <PATH> --issuer-key <PATH> --subject <HEX>
                               --scope <PATH|global> --rights <…> --out <PATH> [.]
```

`issue-delegated` writes **one complete framed credential set** containing both the issuer grant and the leaf. A leaf scope escaping the issuer scope or rights exceeding the issuer maximum are refused up front with the core's own predicates — and re-checked by every verifier regardless.

:::caution[Issuance validates structure and attenuation, not root authenticity]
`issue-delegated` checks that the leaf stays inside the issuer grant it was handed. It does **not** verify that grant's signature against a trusted authority root. Successful issuance is not proof of deployability. `net-mesh subnet inspect` lets you inspect decoded fields and authority IDs, but cannot authenticate them; signature verification against the trusted authority is a separate requirement.
:::

### `issue-control-fact`

Author one signed control fact, written as the outer `SubnetControlFact` frame a node's `apply` door consumes.

```
net-mesh subnet issue-control-fact <descriptor|gateway-advertisement|export-policy|revocation-floor>
                                   --root-key <PATH> --authority <HEX> --scope <PATH|global>
                                   --topology-epoch <N> --revision <N> --out <PATH> [kind-specific flags]
```

The topology epoch is **explicit**: a fact never invents authority movement — reparenting is an operator decision recorded by a new epoch. `revocation-floor` takes `--minimum-generation`; `gateway-advertisement` takes `--gateway`/`--gateway-node`; `export-policy` takes repeatable `--channel` (a canonical channel *name*, or exactly lowercase `0x` + 16 lowercase hex digits — other hex-looking forms are refused, since a shortened value is indistinguishable from the collidable 16-bit wire hint).

### `inspect`

Decode and summarize any subnet artifact file — credential set, issuer grant, or control fact — without private material. Malformed or non-canonical bytes exit non-zero. Pointing it at a key file is refused, and no output path ever renders a seed.

```
net-mesh subnet inspect <FILE>
```

### `remove` / `members`

```
net-mesh subnet remove --root-key <PATH> --authority <HEX> --scope <PATH> \
                       --topology-epoch <N> --revision <N> --subject <HEX> \
                       --minimum-generation <N> --verifier <CONTACT> [--verifier …] \
                       [--rights <attach>] [--state-dir <DIR>] [--dry-run] \
                       [--identity <PATH> --membership <CERT>]
net-mesh subnet members <SCOPE> --state-dir <DIR> \
                        [--verifier <NODE> --root-key <PATH> --authority <HEX> …]
```

`remove` signs a subject floor with the offline root and hands it to each named verifier (`self`, or a contact), reporting each verifier's own signed attestation; `complete` holds only when every named verifier persisted the floor, and unnamed ones are never assumed. Without `--state-dir` the command attaches to each verifier itself; one that belongs to an organization accepts members only, so give it an identity and that identity's membership certificate (or set both in the profile). `members` reports what the node of `--state-dir` issued for the scope and the peers admitted to it there right now — not a global roster.

### `invite` / `join` / `leave` / `activate`

```
net-mesh subnet invite <SCOPE> --state-dir <DIR> [--rights <RIGHTS>] [--require-approval]
net-mesh subnet join <TOKEN> --state-dir <DIR> [--yes] [--switch]
net-mesh subnet leave <SCOPE> --state-dir <DIR>
net-mesh subnet activate <SCOPE> --state-dir <DIR>
```

A standalone subnet link carries the subnet relation only, for a device already on the mesh; the device redeems it over its own session with the node it enrolled with (no PSK is delivered), and the verifier's verdict is reported. `--require-approval` holds issuance until `invite approve`. A device may hold several subnet relations, but only **one active attachment per verifier** is presented: joining a second scope at the same verifier is refused unless `subnet join --switch` is given, and `subnet activate <scope>` switches explicitly — the previous attachment is withdrawn there and stays stored. `leave` records the departure durably (the relation is never presented or renewed again) and asks the verifier to drop the admission; the credential is not revoked.

## `net-mesh node`

### `status`

Report the state of this profile's `net-mesh up` node.

```
net-mesh node status --state-dir <DIR>
```

Liveness comes from the node's lifetime lock and a reply from its authenticated control endpoint — never from a PID or a file's mere presence; a control file without a held lock is reported as stale metadata. The report carries the node's id, entity, public key, bind, PSK **source** (never the PSK), and trust domain; the enrollment endpoint and issuer when it serves enrollment; a joined device's live link and current subnet-leaf expiry; and the adopted org, with `org_state` when a membership is not installed (revoked or invalid).

### `adopt`

Install org ownership on a node. This is the one org-adjacent command that writes to a node's authority directory.

```
net-mesh node adopt --cert <PATH> (--identity <PATH> | --entity <HEX>)
                    [--authority-dir <DIR>] [--floors <PATH>] [--audience <PATH>]
                    [--skew-secs <N>] [--insecure-permissions]
```

Adoption writes three separately versioned files — `owner-membership.json`, `owner-audience.key`, and `revocation-state.json` — under `$XDG_CONFIG_HOME/net-mesh/authority` by default. `--floors` optionally merges a revocation-floor bundle (as written by `net-mesh org issue-floors`) during adoption; the merge runs in certificate pre-write validation, so a certificate the resulting floors would immediately revoke never adopts. `--audience` installs the org's shared owner audience (from `org audience-keygen`) instead of a node-local one, so this node can discover other members' private services. `--skew-secs` is the clock-skew tolerance for the certificate window check: **strict by default**, and hard-capped at the token module's 300-second ceiling, with larger values rejected before anything is written. `--insecure-permissions` permits a permissive mode on the identity file on Unix, and is only meaningful alongside `--identity`.

Like `keygen`, this command refuses rather than falling back to the working directory when the config directory cannot be resolved — the authority directory holds `owner-audience.key`, the raw owner discovery key.

## `net-mesh channel`

Channel credentials for the running node and the offline root. `visibility <name>` and `ls` read a temporary supervisor's channel registry (**Starts a temporary supervisor for this command; does not inspect a running node.**); every other verb acts on the running node or offline.

### `issue-grant`

Offline, on the operator's machine: the channel root — an operator identity file — signs one delegate grant on one canonical channel to an issuing node.

```
net-mesh channel issue-grant --root-identity <PATH> --issuer <ENTITY> --channel <NAME>
                             --out <PATH> [--rights <publish,subscribe>] [--ttl <DURATION>] [--force]
```

`--issuer` is the enrolling node's full 64-hex `issuer`, reported by `up --enroll` and `node status`. The root never reaches the node. `--rights` (default `publish,subscribe`) bounds what the node may grant onward, and every device credential expires with the grant's `--ttl` (default `30d`).

### `serve` / `status` / `publish` / `leave`

On the running node.

```
net-mesh channel serve <NAME> --token-root <ENTITY> [--token-root …] --state-dir <DIR>
net-mesh channel status --state-dir <DIR>
net-mesh channel publish <NAME> --data <TEXT> --state-dir <DIR>
net-mesh channel leave [<NAME>] --state-dir <DIR>
```

`serve` gates a channel so only chains anchored at the given token root(s) may subscribe; it is persisted and re-registered on every `up`. `status` shows the channels this node serves and, for a joined device, its channel credential — subscribe ACK and publish readiness, never a roster of other members. `publish` sends one payload through the node's own local gate: `gate: passed` means this node's production gate accepted it, `gate: open` means the channel is ungated here (no credential evidence), and a denial carries the gate's reason; delivery counts are this node's sends, not subscriber receipts. `leave` records the departure durably, then acknowledges the unsubscribe and removes exactly the installed publish credential (`publish_stop: confirmed` or `unconfirmed`); it is not revocation.

### `invite` / `join`

Standalone channel links add a channel to a device already on the mesh.

```
net-mesh channel invite <NAME> --rights <RIGHTS> --state-dir <DIR> [--require-approval]
net-mesh channel join <TOKEN> --state-dir <DIR> [--yes]
```

One link carries one channel and its rights (`publish`, `subscribe` or `publish,subscribe`); subscribe sends the device to this node as publisher, so the channel must be served here first. `--require-approval` holds issuance until `invite approve`. A device holds **one active credential per channel**: a second is refused until the active one is left, and a rejoin after `channel leave` takes a fresh link — the spent one stays spent.

## Exit codes

Across all `net-mesh` subcommands:

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Generic error |
| `2` | Invalid arguments / parse failure |
| `3` | SDK error (a `net-sdk` operation failed — transfer, query, …) |
| `4` | `net-mesh ice`: simulation blocked |
| `5` | `net-mesh ice`: operator policy rejected |
| `6` | Connection failure (no holder, unreachable peer, session refused) |
| `7` | Timeout |
| `8` | Confirmation refused (a required confirmation was declined) |
| `10` | Reserved daemon-factory error |
| `11` | Reserved MeshDB query parse error |
| `12` | Reserved predicate parse error |
| `13` | `net-mesh ice`: an operator signature failed cryptographic verification |
| `14` | `net-mesh typegen diff --exit-code`: a BREAKING change was detected |

Errors are plain `net-mesh: ...` messages on stderr, not a JSON error-envelope contract. Use exit codes for failure handling.
