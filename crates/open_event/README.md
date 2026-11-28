# open_event

The Lambda that opens the event: the one-time step that turns the pre-queue registrations into a
randomly ordered line. An EventBridge schedule fires it at the event's start time, and the admin
console can invoke the same function to open now.

It writes nothing before the draw closes (`wr_common::DRAW_GRACE` after the start time), then
waits for the join queue to catch up so that on-time joins are in the cohort
([ADR-0042](../../docs/adr/0042-the-open-waits-out-the-join-backlog.md)). It then reads the ten
pre-queue shard counts, never the rows, folds them into prefix offsets and a cohort size `N`,
generates the permutation seed, and writes seed, offsets, count, the active phase and
`queue_counter = N` in **one conditional `UpdateItem`**. The condition (no seed yet, phase is
`pre_queue`) makes a retry or a double-fire open exactly once, and starting `queue_counter` at `N`
numbers live joiners behind the whole cohort.

After the open, a visitor's position is `PRP(seed, offset[s] + l, N)`, computed on read by
[`read`](../read) and [`generate_token`](../generate_token)
([ADR-0002](../../docs/adr/0002-seeded-permutation-not-materialised-shuffle.md)).

## Layout

| File | Role |
| --- | --- |
| `src/lib.rs` | The open logic, generic over a `Store` port. AWS-free. |
| `src/dynamo.rs` | The DynamoDB-backed `Store`. |
| `src/sqs.rs` | The join queue's waiting count, half of the backlog the open waits out. |
| `src/main.rs` | Lambda runtime wiring and environment variables. |

```bash
cargo test -p open_event
```
