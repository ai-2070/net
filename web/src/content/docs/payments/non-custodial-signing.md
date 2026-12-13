---
title: Non-Custodial Signing
description: Net never holds a settlement key. It cannot move your funds, because it never has the ability to — by construction, not by policy.
---
# Non-custodial signing

Net never holds a settlement key. It cannot move your funds, because it never has
the ability to — by construction, not by policy. Signing is a **seam**: Net hands
out a typed operation and gets a signature back; the key stays on the other side
of that boundary.

## Identity keys are not settlement keys

A node's mesh identity (its ed25519 entity key) signs Net envelopes — quotes,
verifications, billing events. That is a *different key* from whatever settles
value on a chain. Net uses the identity key for the commercial facts and never
touches the settlement key.

## The `SchemeSigner` seam

Settlement signing goes through `SchemeSigner`: it takes a **typed operation**
and returns a **signature / signed artifact**. There is deliberately **no
raw-bytes signing method** — nothing can ask the seam to "sign these arbitrary
bytes." Per scheme:

- **eip155** — `ExternalSigner`: an EIP-712 / EIP-3009 typed-data document in, a
  signature out.
- **solana** — `ExternalSvmSigner`: an SPL transfer *intent* in, a
  partially-signed transaction out.
- **xrpl** — `ExternalXrplSigner`: an XRPL payment *intent* in, a presigned
  Payment blob out.

The typed document and the returned artifact are the *only* things that cross the
boundary — in the language bindings, the signer is a callback that receives the
typed intent as JSON and returns the artifact string. Key material is
unrepresentable across the seam.

The Rust trait says it plainly — an address to pay from, and one method per typed
document. Nothing takes `&[u8]`:

```rust
use async_trait::async_trait;
use net_payments::flow::signer::SignerError;
use net_payments::x402::schemes::exact_svm::SvmTransferIntent;
use net_payments::x402::schemes::exact_xrpl::XrplPaymentIntent;
use serde_json::Value;

#[async_trait]
pub trait SchemeSigner: Send + Sync {
    /// The payer address this signer controls.
    fn address(&self) -> String;

    /// EIP-712 typed data in, `0x…` r‖s‖v signature out.
    async fn sign_typed_data(&self, typed_data: &Value) -> Result<String, SignerError>;

    /// SPL transfer intent in, base64 partially-signed transaction out.
    async fn sign_svm_transfer(&self, intent: &SvmTransferIntent)
        -> Result<String, SignerError>;

    /// XRPL payment intent in, hex presigned Payment blob out.
    async fn sign_xrpl_payment(&self, intent: &XrplPaymentIntent)
        -> Result<String, SignerError>;
}
```

The Solana and XRPL methods carry default implementations that return a
**structured refusal**, and the Solana and XRPL signers refuse typed data the
same way, so a signer registered under the wrong namespace fails closed rather
than authoring something it doesn't understand.

Wiring your own wallet is a callback — Net calls it with the typed document and
takes back the artifact. In Rust you build an `ExternalSigner` and register it on
the caller payment flow under its namespace. In TypeScript and Python you pass
the payer address and the callback when you create the capability gateway, which
builds the same `ExternalSigner` underneath:

```rust
use std::sync::Arc;
use net_payments::flow::signer::{ExternalSigner, SignerError};

let signer = ExternalSigner::new("0xYourPayerAddress", move |typed_data| {
    let wallet = my_wallet.clone();
    Box::pin(async move {
        // Hand `typed_data` to the wallet / HSM / remote signer.
        // A policy-bearing wallet inspects amount, asset and recipient here.
        wallet
            .sign_typed_data(typed_data)
            .await
            .map_err(|e| SignerError::new(e.to_string()))
    })
});
// `flow` is your `CallerPaymentFlow`.
let flow = flow.with_signer("eip155", Arc::new(signer));
```

```typescript
import { createCapabilityGateway } from '@net-mesh/sdk';

const gateway = createCapabilityGateway(node, {
  paymentPolicyPath: 'state/spend-policy.json',
  paymentSigner: {
    address: '0xYourPayerAddress',
    // Receives the EIP-712 document as a JSON string.
    // A policy-bearing wallet inspects amount, asset and recipient here.
    sign: async (typedDataJson) => myWallet.signTypedData(JSON.parse(typedDataJson)),
  },
});
```

```python
import json
from net_sdk.payments import create_capability_gateway

def sign(typed_data_json: str) -> str:
    # Receives the EIP-712 document as a JSON string.
    # A policy-bearing wallet inspects amount, asset and recipient here.
    return my_wallet.sign_typed_data(json.loads(typed_data_json))

gateway = create_capability_gateway(
    node,
    payment_policy_path="state/spend-policy.json",
    payment_signer_address="0xYourPayerAddress",
    payment_signer=sign,
)
```

The wallet object in each snippet is yours; Net only sees the string it returns.
The TypeScript callback is async and returns a `Promise<string>`. The Python
callback is a plain synchronous callable that returns a `str`. Go has no payment
flow, so it has no signer surface.

The Solana and XRPL signers have the same shape under their own names:

| Scheme | Rust | TypeScript option | Python keywords |
|---|---|---|---|
| eip155 | `ExternalSigner` | `paymentSigner` | `payment_signer_address`, `payment_signer` |
| solana | `ExternalSvmSigner` | `paymentSignerSvm` | `payment_signer_svm_address`, `payment_signer_svm` |
| xrpl | `ExternalXrplSigner` | `paymentSignerXrpl` | `payment_signer_xrpl_address`, `payment_signer_xrpl` |

In TypeScript and Python, a signer needs the spend-policy path, and an address
without its callback (or the reverse) is a construction error. All three schemes
can be configured on one gateway. The gateway constructors take no argument that
accepts key material.

The TypeScript binding waits up to 60 seconds for the callback. The timeout does
not cancel the callback: a slow wallet can still prompt and sign after the payment
has already failed. No funds move, because that signature is never used, but
treat a signer timeout as indeterminate rather than as "the wallet did nothing".

That callback is the whole boundary. Net constructed the document, so it knows
what it asked for; your wallet holds the key, so it decides whether to grant it.
Neither side needs the other's secret.

## Production vs. testnet

- **`ExternalSigner*`** is the production path: the key lives in the caller's own
  wallet / signer, wherever that is, and never enters Net.
- **`DevLocalSigner`** exists for **testnet only** and is gated behind an
  explicit `unsafe-dev-signer` feature of the Rust crate — never a production
  dependency. The TypeScript and Python surfaces have no equivalent; the callback
  is the only way in.

## Why this shapes the docs

Because there is no custody and no raw-signing path, no page shows Net "holding",
"moving", or "signing on behalf of" anyone. The strongest thing Net signs is a
typed commercial fact with its own identity key; value moves only when the
key-holder, outside Net, signs the typed intent the seam handed them.
