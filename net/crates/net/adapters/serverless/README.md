# net-forward

Lets serverless functions offer and call the capabilities of one organization on a Net
mesh. A function cannot hold a mesh session, so this process holds one for it: a node
for each deployment, with the deployment's own identity. Functions talk to it over
HTTPS with [`@net-mesh/serverless`](../../sdk-serverless).

What goes over HTTPS is fixed in
[Serverless Contract v1](../../../../../docs/internal/plans/SERVERLESS_CONTRACT_V1.md).

## Set up

```bash
net-forward --state DIR init --organization ORG_ID --psk-file mesh.psk
net-forward --state DIR add orders --scope scope.json   # prints its identity and workload key
```

For every identity the organization signs, on the machine that has its root key:

```bash
net-mesh org issue-cert … --ttl-secs 2592000   # 30 days, which a roster allows by default; the default here is a year
net-mesh node adopt … --audience … --authority-dir DIR/deployments/orders/authority
net-mesh org grant-dispatcher …       # only to call; save as deployments/orders/dispatcher-NAME.json
net-mesh org sign-forward-roster --deployment orders=ENTITY@GENERATION \
    --out roster.json --kill-out kill.json …
```

`roster.json` goes into the state directory. **`kill.json` does not**: keep it where
whoever has to stop the forward finds it. Then `net-forward --state DIR run`.

On Windows, restrict the state directory to the forward's own account yourself: its
files take the permissions of the directory. Elsewhere they are made readable for their
owner only.

`forward.json` says what the operator decides: `peers` to connect to, `partners` whose
members may connect, and `hosts` that functions may be on. Nothing is allowed there by
default.

The forward listens on loopback without TLS. Put a proxy that ends TLS in front of it,
and give that proxy the forward's port only. Let it buffer request bodies, as most do by
default: a signature can be checked only once the whole body is there, so up to 64
bodies for each deployment may be on their way from somebody who merely knows its name.

To **call**, a deployment needs a dispatcher grant, and for a partner's capability the
partner's grant too (`grant-NAME.json` with `audience-NAME.key`). Membership alone lets it
offer. Callers with only a token share one identity, which `net-forward add-shared`
makes: providers see that one, and the log here says which token it was.

## Run

| | |
|---|---|
| What has to be renewed | `net-forward status`, first item; `GET /v1/health` has the number and the first date |
| Renew a grant | Replace the file, then restart the forward |
| Renew a certificate | `net-mesh org issue-cert … --ttl-secs …`, then `net-mesh node adopt --cert … --authority-dir DIR/deployments/LABEL/authority`, then restart the forward |
| Renew what a function may do | A later `expires_at` in `deployments/LABEL/deployment.json`, then restart the forward. When it passes, everything that the deployment offers ends |
| What was left out at the start | `net-forward status`, `refused` (identities) and `unusable` (single grants) |
| End one token, and all made from it | `net-forward revoke-token ID` |
| End what one function may do | `net-forward disable LABEL` |
| End everything | `net-mesh org kill-forward --bundle kill.json --verifier NODE …`, at every node of the organization and at every partner's provider that the deployments can call |

**Stopping the process is not a kill.** It holds the keys of every hosted identity, and
so does any copy of the state directory. Only the kill bundle ends those, at each node
that has applied it. The command lists the nodes that have not confirmed. A node that is
left out, also a partner's, accepts the identities until the bundle reaches it or their
certificates end.

**A new roster needs the old kill bundle.** An identity that you take off the roster is
still in every older copy of the state directory. Give the last bundle to
`sign-forward-roster` with `--previous-kill`, and the new one ends that identity, too.

## Bounds

- **No choice by speed.** Of two providers, a call goes to the one with which its caller
  has fewer calls open; of more, two are picked at random and compared. If all are level,
  it always goes to the same one. How fast each of
  them is, or whether a function has to start first, is not known and not considered.
- **One attempt.** Nothing is sent twice, whatever becomes of it. Only the caller knows
  whether repeating an `unknown` outcome does harm.
- **256 deliveries** to functions at once, and 64 to one deployment.
- **32 deployments** in one forward, 16 unless configured. Each has a node with a
  session to every other. On an Apple M-series machine with a debug build, 32 took
  about 180 MiB and most of one core while idle; 16 took about 65 MiB and a third of
  one. `cargo run --example capacity -- 32` measures it.
- **A withdrawn or expired registration** is not called any more at once; expiry is
  noticed within a second. Members of the organization usually stop finding it at once
  too, and within 10 seconds when the deployment changes often. A **partner** may find
  a withdrawn capability for up to 5 more minutes. Its calls are refused meanwhile, and
  nothing runs.
- **A restart** keeps registrations, tokens and revocations. It refills the quotas, and
  the forward answers `restarting` for its first 5 seconds.
