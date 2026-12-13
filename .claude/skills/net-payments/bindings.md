# Cross-language surface — routing

**Logic never lives in bindings.** The whole payment engine — envelopes,
canonicalization, facilitator interface, spend policy, verification, signing
seam — is the Rust crate `net-payments`. Bindings expose *references* into it;
they never re-implement money logic. That single rule explains most of what
follows, including why Go can prove it encodes a payment correctly and still
cannot make one.

**Get the language right first.** Then load one companion, not five.

| Your project is in | Read | Short version |
|---|---|---|
| Rust | `bindings/rust.md` | The whole thing |
| Python | `bindings/python.md` | Provider + gateway verbs (pricing, publishing a paid capability, billing, invoke and approval, paid A2A) through the `net_sdk` factories. x402 envelopes/carry (`PaymentHttpClient`) and facilitator verify/settle stay `core-only` — import from `net` |
| Node / TypeScript | `bindings/typescript.md` | Provider + gateway verbs (pricing, publishing a paid capability, billing, invoke and approval, paid A2A) through the `@net-mesh/sdk` factories. x402 envelopes/carry (`PaymentHttpClient`) and facilitator verify/settle stay `core-only` — import from `@net-mesh/core` |
| Go | `bindings/go.md` | No payments API. Conformance test only |
| C | `bindings/c.md` | No payments API at all |

`bindings/coverage.md` is the per-operation matrix and the authoritative answer
to "does this language have X". Read it before promising a caller flow.

**If no language is established yet, ask.** Do not default to Rust.

## The single most common wrong assumption

**The ergonomic wrapper adapts handles; it is not a second payments API.**
`@net-mesh/sdk` exports `createPaymentProvider` and `createCapabilityGateway`;
`net_sdk` exports `create_payment_provider` and `create_capability_gateway`, plus
`create_async_capability_gateway` for the awaitable search / describe / invoke
surface only. Each takes an SDK `MeshNode` and returns the **native** object, so
every provider and gateway verb is the binding's own, reached through the
wrapper.

Beside the factories, each wrapper exports the A2A org-caller setter — its own
function, which picks the native slot by target type, present unconditionally —
and re-exports a handful of native names, so a paid-A2A program never imports
the low-level package:

| Wrapper | Also exports |
|---|---|
| `@net-mesh/sdk` | `setA2aOrgCaller`; the `CapabilityGateway` class; `a2aDocument`, `a2aU64`; `classifyError`, `PaymentRefusedError`, `JournalOwnedElsewhereError`, `A2aInvalidArgumentError`; the option types `PaymentProviderOptions`, `CapabilityGatewayOptions`, `PaymentSignerOptions` |
| `net_sdk` | `set_a2a_org_caller` (always); the classes `PaymentProvider`, `CapabilityGateway`, `AsyncCapabilityGateway` and the errors `PaymentRefused`, `JournalOwnedElsewhere` — each of these present only if the wheel was built with its feature |

What the wrapper does **not** carry is the free pricing function and the
outbound HTTP-402 client: `buildPricingTerms` / `build_pricing_terms` and
`PaymentHttpClient` (plus Python's `AsyncPaymentHttpClient`). Those live only in
`@net-mesh/core` and `net`, and importing one from the wrapper fails in a way
that looks like a missing feature rather than a wrong package. `@net-mesh/sdk`
does not export the `PaymentProvider` class either — construct it with the
factory, or import it from `@net-mesh/core`.

There is also **no `@net-mesh/payments` package**. The name is reserved and
unpublished; everything ships inside `@net-mesh/core`.

## The one invariant every binding upholds

x402 documents are always carried as base64 of preserved bytes and **never
re-serialized through a binding's own JSON encoder.** The golden-vector
verifiers in each language exist precisely to prove byte-preservation holds
across the language boundary — that is their whole job (`testing.md`).

This is why Go has a payments *test* and no payments *API*: the conformance
obligation is real even where the surface is not.

## Further reading

- [What It Is (and Is Not)](https://ai2070.net/docs/payments/what-net-payments-is)
