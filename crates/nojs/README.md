# nojs

The queue for a visitor without JavaScript
([ADR-0037](../../docs/adr/0037-no-javascript-queue.md)). The waiting page is a JavaScript state
machine; a browser that runs no script gets a plain form instead, and this Lambda does in the
server what `waiting.js` does in the browser.

- `POST /_wr/v1/enter` mints the same identity the script would (a UUIDv7 request id and a
  possession secret, [ADR-0035](../../docs/adr/0035-request-id-proof-of-possession.md)), keeps it
  in an `HttpOnly` cookie, and puts the same message on the same join queue, so
  [`assign_position`](../assign_position) cannot tell the two kinds of visitor apart.
- `GET /_wr/v1/wait` is a server-rendered page that refreshes itself. Each load runs
  `generate_token::admit` and either shows the visitor their place or sets the session cookie and
  sends them on.

It depends on [`generate_token`](../generate_token)'s library so that a session is only ever
minted by one code path. The function has its own small reserved concurrency, so a flood of form
posts cannot take capacity from the other paths. These paths must never be WAF-challenged
([ADR-0038](../../docs/adr/0038-edge-web-acl-on-flat-rate-plan.md)).

## Layout

| File | Role |
| --- | --- |
| `src/lib.rs` | Enter and wait logic. AWS-free: the join queue is a port, the store is `generate_token`'s. |
| `src/sqs.rs` | The SQS-backed join queue. |
| `src/page.rs`, `templates/wait.html` | The server-rendered waiting page (askama). |
| `src/http.rs` | The API Gateway handler. |
| `src/main.rs` | Lambda runtime wiring and environment variables. |

```bash
cargo test -p nojs
```
