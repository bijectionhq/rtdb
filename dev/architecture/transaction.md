# Transaction subsystem

Spec: [transaction.allium](../../spec/transaction.allium) · Lean namespace: `RTDB.Transaction` · Crates: `rtdb-tx`, `rtdb-session`, `rtdb-wire`, `rtdb-adapter-api`, `rtdb-data-api`, `rtdb-cell-api`, `rtdb-flight-sql`, `rtdb-pgwire`.

## Scope and invariants

`rtdb-session` owns connection state, transaction begin/buffer/commit/rollback, access mode (`read_only` | `read_write`), read basis, and prepared-statement caching.
`rtdb-tx` evaluates `HistoryWindow` (`not_before`, `before`) against assigned keeper-witnessed time (refusing `Outside(Early | Late)` terminally and returning retryable `NotYet` when `witnessed_lo < not_before`), checks generic `Guard::{Unchanged, Absent}` against `read`'s `QueryClaim` at the order point, and records keyed retry receipts under `(namespace, retry_key)`.
Every outcome is a typed per-family refusal or `Anomaly` carrying `rtdb-error-bin` and explicitly stating `NOT_APPLIED` or `MAY_HAVE_APPLIED`.
The generic adapter seam splits into `rtdb.data.v1` (`rtdb-data-api`) and `rtdb.cell.v1` (`rtdb-cell-api`), published through `rtdb-adapter-api` and `rtdb-wire`.
Regular expressions across SQL and XTQL run in guaranteed linear time via `rtdb-lang::regex`.
