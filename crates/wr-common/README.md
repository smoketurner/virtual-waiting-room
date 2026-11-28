# wr-common

The shared library every Lambda in the waiting room builds on. It holds the rules that more than
one function must agree on, so that they are written once: how a place in line is computed, what
the DynamoDB items look like, how a session is signed.

It is AWS-free apart from the `AttributeValue` type used to build item maps. The Lambdas own the
SDK clients and pass values through these types, so everything here is tested without AWS.

## Modules

| Module | What it holds |
| --- | --- |
| `permutation` | The seeded Feistel permutation that turns a registration index into a queue position on read ([ADR-0002](../../docs/adr/0002-seeded-permutation-not-materialised-shuffle.md)), and `assembly`, which rebuilds that index from a pre-queue shard and local index ([ADR-0015](../../docs/adr/0015-stripe-prequeue-counter.md)). |
| `ids` | Identifier newtypes and the event `Phase`. |
| `items` | The DynamoDB item shapes, and `StoredControl` / `AdmissionControl` / `resolve`. |
| `expr` | Every DynamoDB key, update expression and condition fragment. Keys are built here, never at a call site. |
| `crypto` | Session signing and verification (HS256 JWTs, `aws-lc-rs`), the proof-of-possession digest behind a request id, and IP tags. |
| `rules` | `ProtectionRule` and its compact wire encoding for the gate's CloudFront KeyValueStore. |
| `turns` | Calls, shelves and held turns: `TURN_HOLD`, `OPEN_SETTLE`, `TURN_MARGIN`, `turn_of` ([ADR-0043](../../docs/adr/0043-held-turns-and-join-order.md)). |
| `http` | What the API Gateway handlers share about a request. |

The whole public surface is re-exported flat: callers write `wr_common::Phase`, not a path that
names the module.

## Conformance vectors

The edge gate is a CloudFront Function written in JavaScript that must verify the credentials and
match the rules this crate produces. `tests/vectors.rs` generates the cross-language vectors under
`tests/vectors/`, and `infra/modules/edge/tests/*.conformance.test.js` check the function against
them.

## Testing

```bash
cargo test -p wr-common
cargo test -p wr-common prop_bijective   # one test
```

The permutation's bijectivity and uniformity, the frozen wire encodings and contiguous shard
assembly are proven here; see [`.kiro/steering/testing.md`](../../.kiro/steering/testing.md).
