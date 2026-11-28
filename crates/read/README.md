# read

The Lambda behind the two public read endpoints the waiting page polls:

- `GET /_wr/v1/status`: the event's public state (phase, now serving, the values needed to check
  the draw). It takes no cookies and is cached at CloudFront for one second, so origin load does
  not grow with the number of people waiting
  ([ADR-0013](../../docs/adr/0013-cache-behaviour-separation.md)).
- `GET /_wr/v1/queue_num?event_id&request_id`: one visitor's place in line. For a pre-queue
  registration it is computed here from the stored seed, shard and local index; it is never
  stored ([ADR-0002](../../docs/adr/0002-seeded-permutation-not-materialised-shuffle.md)).

It only reads. Nothing here changes the queue.

## Layout

| File | Role |
| --- | --- |
| `src/lib.rs` | The `/status` payload and position resolution: pure functions over the domain types. |
| `src/dynamo.rs` | The DynamoDB-backed `Store`. |
| `src/http.rs` | The API Gateway handler, generic over the `Store` and taking its time from the request. |
| `src/main.rs` | Lambda runtime wiring and environment variables. |

```bash
cargo test -p read
```
