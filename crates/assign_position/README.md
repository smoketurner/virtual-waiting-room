# assign_position

The Lambda that gives every joiner a place in line. It is the consumer of the SQS join queue:
`/_wr/v1/join` is a direct API Gateway-to-SQS integration, so this is the first compute a join
touches, and it runs on batches rather than per request.

Each batch reads the event's `Counters` item once and takes one of three paths:

- **Pre-queue** (the event has not opened and its phase is `pre_queue`): deduplicate by
  `request_id`, claim a contiguous block of local indices on one randomly drawn shard, and write
  `PreQueue` rows. The position itself is not stored; it is computed on read once the event opens.
- **Live join** (the event has opened): sort by `SentTimestamp`, claim a contiguous block of
  `queue_counter` with one `UpdateItem`, and write one `Positions` row per valid record. Gaps are
  acceptable; duplicates are not.
- **Rejected** (no event item, or an unopened event outside `pre_queue`): fail the records and
  claim nothing.

A join accepted after the draw closed but processed before the open is written is sent back to
the queue with `ChangeMessageVisibility` and counted as deferred
([ADR-0042](../../docs/adr/0042-the-open-waits-out-the-join-backlog.md),
[ADR-0043](../../docs/adr/0043-held-turns-and-join-order.md)). Malformed records are dropped and
counted, never retried.

## Layout

| File | Role |
| --- | --- |
| `src/lib.rs` | The batch logic, generic over a `Store` port. AWS-free. |
| `src/dynamo.rs` | The DynamoDB-backed `Store`. |
| `src/sqs.rs` | The join queue, for sending a join back to wait for the open. |
| `src/handler.rs` | The SQS event handler: a batch in, the ids to retry out. |
| `src/main.rs` | Lambda runtime wiring and environment variables. |

See [`docs/DESIGN.md`](../../docs/DESIGN.md) for the mechanism and
[ADR-0015](../../docs/adr/0015-stripe-prequeue-counter.md) for the striped counter.

```bash
cargo test -p assign_position
```
