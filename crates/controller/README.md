# controller

The Lambda that lets people in. It bounds admission by **origin concurrency**: the most sessions
the protected site takes at once ([ADR-0041](../../docs/adr/0041-meter-origin-concurrency.md)).

Each pass works out the free spots (`origin_concurrency`, less the spots in use, less the spots
still held for earlier calls) and **calls** that many places in line by advancing
`serving_counter`. Each called visitor's spot is held for `wr_common::TURN_HOLD` on that call's
own shelf of arrivals counters; a spot not taken in time is called for the next place in line
([ADR-0043](../../docs/adr/0043-held-turns-and-join-order.md)). Spots in use are counted from an
admission log (`EVT#{event_id}#LOG`), since a session ends exactly `SESSION_TTL_SECS` after the
visitor was let in. `SESSION_TTL_SECS` must match the value [`generate_token`](../generate_token)
mints with.

A pass runs only when the event is `Active` and the operator's admission control is `Open`. The
controller expires nothing: a row lives until its DynamoDB TTL
([ADR-0031](../../docs/adr/0031-remove-controller-driven-expiry.md)).

It is a **Lambda durable function**
([ADR-0022](../../docs/adr/0022-durable-controller-cadence.md)). The schedule fires once a minute
and each execution runs six passes ten seconds apart; each pass is a checkpointed step and each
gap a durable wait, so the waiting is not billed.

All arithmetic here is checked or saturating. The release profile has no overflow checks, and a
wrapped subtraction would let in a damaging burst.

## Layout

| File | Role |
| --- | --- |
| `src/lib.rs` | The pass: free spots, calls and the admission log, generic over a `Store` port. AWS-free. |
| `src/dynamo.rs` | The DynamoDB-backed `Store`. |
| `src/main.rs` | The durable execution: passes, waits and runtime wiring. |

```bash
cargo test -p controller
```
