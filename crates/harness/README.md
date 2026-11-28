# harness

The local test tools. This crate is not deployed: it runs the waiting room on a developer's
machine and checks the design's claims against what happened. Usage and the claims checked are in
[`docs/LOCAL_STACK.md`](../../docs/LOCAL_STACK.md).

Two binaries share one set of models:

- **`stack`** (`make stack`): runs the shipped Lambda binaries as local processes behind a Lambda
  Runtime API host, against the AWS Emulator for DynamoDB and SSM (`make stack-emulator`). The
  shipped CloudFront Function decides every protected request.
- **`sim`** (`make sim`): runs the functions' own library code in one process over in-memory
  tables on tokio's paused clock, so a run of hours at real scale takes as long as its work.

Both drive the same request code as Lambda, which is why every Lambda crate keeps its handler in
its library and takes its time from the event.

## Layout

| Path | Role |
| --- | --- |
| `src/visitor.rs` | One visitor following the protocol `waiting.js` runs in a browser. |
| `src/edge.rs` | CloudFront and API Gateway: behaviours, caching and collapsing, throttles. |
| `src/queue.rs` | The SQS join queue and its event source mapping. |
| `src/backend.rs` | What answers the edge: the shipped binaries, or the libraries over `memory`. |
| `src/memory.rs` | The tables in memory, implementing each function's `Store` under the same conditions as its `dynamo.rs`. |
| `src/scenario.rs`, `src/clock.rs`, `src/rng.rs` | What a run asks for, its clock, and a seeded generator so a run repeats exactly. |
| `src/metrics.rs`, `src/report.rs` | Per-second counts of what the edge saw, and the claims checked against a run. |
| `src/bin/stack/` | The `stack` binary: the Lambda Runtime API host and the AWS endpoint in front of the emulator. |
| `src/bin/sim/` | The `sim` binary. |
| `js/` | Node helpers: `gate-sidecar.js` serves the shipped gate function over HTTP; `page-driver.js` runs the shipped `waiting.js` against the local edge. |
| `emulator/` | The Dockerfile for the AWS Emulator image. |

Unlike the rest of the workspace, this crate may print to stdout: its measurements are read by a
person at a terminal.

```bash
cargo test -p harness
```
