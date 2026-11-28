# generate_token

The Lambda behind `POST /_wr/v1/generate_token`: where a visitor whose turn has come exchanges
their request id for a session. It is the only place a session is minted.

It checks the visitor's place in line against `serving_counter` (resolving the operator's
admission control through `wr_common::resolve`), finds their call in the `Counters` item, takes
their held spot from that call's shelf with a conditional `ADD`, and signs an HMAC-SHA256 session
cookie with `wr_common::crypto`. The CloudFront Function gate verifies that cookie at the edge on
every later request, so an admitted visitor reaches the origin with no compute in the path
([ADR-0021](../../docs/adr/0021-edge-function-gate.md)).

| Answer | Meaning |
| --- | --- |
| 200 + `Set-Cookie` | Admitted. A visitor already admitted re-mints into the same visit, without taking another spot. |
| 425 | Not yet called, or the spot is not yet written. |
| 410 | The turn was missed (`reason: "turn_missed"`), or the session has ended. The page takes a new place at the back. |
| 409 | The event is not open, or admission is paused. |
| 404 / 403 | No such place in line, or the caller does not hold its possession secret. |

It is the only writer of the arrivals counters' `n`, which [`controller`](../controller) reads
back. The signing key is read from SSM once at init.

The library is also a dependency of [`nojs`](../nojs), which admits through
`generate_token::admit` rather than minting sessions itself.

## Layout

| File | Role |
| --- | --- |
| `src/lib.rs` | The admission decision, generic over a `Store` port. AWS-free. |
| `src/dynamo.rs` | The DynamoDB-backed `Store`. |
| `src/http.rs` | The API Gateway handler, generic over the `Store` and taking its time from the request. |
| `src/main.rs` | Lambda runtime wiring, environment variables and the signing key. |

```bash
cargo test -p generate_token
```
