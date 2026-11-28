# admin

The operator's control plane: the console at `/_wr/admin` and the actions behind it. It is where
an operator schedules and opens an event, changes its phase, pauses or fails open admission, sets
origin concurrency and the visitor message, edits the gate's protection rules, and reads the
pre-event readiness checks.

It is an Axum Lambda behind API Gateway, rendering askama compile-time templates styled with one
self-contained stylesheet: no React, no bundler, no runtime npm dependency
([ADR-0014](../../docs/adr/0014-admin-ui-askama-cloudscape-tokens.md),
[ADR-0018](../../docs/adr/0018-admin-vouch-design-language.md)). Core operator actions work with
JavaScript disabled, and the UI adds no capability the admin API lacks.

Login is OIDC Authorization Code + PKCE with sessions in DynamoDB
([ADR-0016](../../docs/adr/0016-admin-oidc-dynamodb-sessions.md)). Every state-changing request
must be same-origin and carry the session's `csrf` form field; `operator::guard_writes` enforces
this by method on the whole router, so a new POST route is covered without adding anything.

## Layout

| File | Role |
| --- | --- |
| `src/lib.rs` | Phase-transition rules and operator actions as changes to the `Counters` item, generic over a `Store` port. AWS-free. |
| `src/dynamo.rs` | The DynamoDB-backed `Store`. |
| `src/main.rs` | The Axum router and Lambda runtime wiring. |
| `src/oidc.rs`, `src/sessions.rs` | The login flow, and its pending logins and sessions in the `Tokens` table. |
| `src/operator.rs` | Who may act, and the write guard (same-origin + CSRF). |
| `src/security.rs` | The CSP nonce and hardening response headers. |
| `src/arrival.rs` | The request's arrival instant, stamped once and passed down. |
| `src/edge.rs` | Writer of the gate's config in the CloudFront KeyValueStore (SigV4A). |
| `src/scheduler.rs` | Arms or disables the one-time schedule that fires [`open_event`](../open_event). |
| `src/opener.rs` | Opens the event now, by invoking `open_event`. |
| `src/readiness.rs`, `src/probe.rs` | The readiness panel: pure judgement, and the read-only AWS calls that feed it. |
| `src/templates.rs`, `templates/`, `static/` | The dashboard templates, stylesheet and fonts. |
| `tests/runbook.rs` | Keeps the readiness checklist in [`docs/RUNBOOK.md`](../../docs/RUNBOOK.md) in step with the code. |

## Cryptography

The OIDC login and the KeyValueStore writer are the two places in the workspace allowed to use
RustCrypto; see [`.kiro/steering/tech.md`](../../.kiro/steering/tech.md). Neither mints or
verifies a visitor's credential.

```bash
cargo test -p admin
```
