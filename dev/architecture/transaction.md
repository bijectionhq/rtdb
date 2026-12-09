# Transaction subsystem

Spec: [transaction.allium](../../spec/transaction.allium) · Lean namespace: `RTDB.Transaction` · Crates: `rtdb-tx`, `rtdb-session`, `rtdb-wire`, `rtdb-adapter-api`, `rtdb-data-api`, `rtdb-cell-api`, `rtdb-flight-sql`, `rtdb-pgwire`.

## Scope and invariants

`rtdb-session` owns connection state, transaction begin/buffer/commit/rollback, access mode (`read_only` | `read_write`), read basis, and prepared-statement caching.
A session's transaction is one `rtdb_session::session::TxnState` value (`Idle | Reading | Writing | Failed`), swapped whole: a failed transaction is its own phase holding no reads or writes, there is no closed phase (`Session::close(self)` consumes the session; pgwire's `ProtocolSession::close(self)` consumes its frontend, and Flight's `ConnectionResource` and ffi's `SessionHandle` hold `Option<Session>`, taken on close), and only a writing transaction carries a client retry key, fixed before its first statement.
Its commit reaches the writer under that key (or, without one, a `Session` key minted for the commit call), with the key's `not_after` on the request, through one call-local `rtdb_session::txn::Submitting` loop that resubmits the same request after every non-deciding or in-doubt reply within `min(statement deadline, not_after)`.
The node's one `rtdb_session::host::SessionHost` holds the pool's `SessionStateKeyring`: the host stages its key through `rtdb_unit_store::crypt::session_state::SessionStateKeys` (a `pool_keys::PoolKeys` purpose beside the due-signing keys, wrapped under the domain KMS key in both key buckets), so every node of a pool seals and opens portable session state under the same key.
pgwire, Flight SQL (`ServerDriver::*(…, sessions: SessionHost, …)`, tickets sealed under the host's keyring) and native (`NativeService::new(sessions, …)`) are all built over that one `SessionHost`.
`rtdb-tx` evaluates `HistoryWindow` (`not_before`, `before`) against assigned keeper-witnessed time (refusing `Outside(Early | Late)` terminally and returning retryable `NotYet` when `witnessed_lo < not_before`), checks generic `Guard::{Unchanged, Absent}` against `read`'s `QueryClaim` at the order point, and records keyed retry receipts under `(namespace, retry_key)`.
Every outcome is a typed per-family refusal or `Anomaly` carrying `rtdb-error-bin` and explicitly stating `NOT_APPLIED` or `MAY_HAVE_APPLIED`.
The generic adapter seam splits into `rtdb.data.v1` (`rtdb-data-api`) and `rtdb.cell.v1` (`rtdb-cell-api`), published through `rtdb-adapter-api` and `rtdb-wire`.
`rtdb.data.v1` serves typed tables (`rtdb_tx::typed`): declared columns over the system columns `_id`, `_place` and `_units`, native valid time, and an optional `_expires`.
A typed table is an ordinary table keyed by `_id`; its definition is a row of `sys._tables`, and a replacing definition drops the table to a new generation.
`rtdb_tx::adapter::SubmitJudge` judges a typed submission at one ordered predecessor: predicate guards, puts with commit terms, deletes, bounded adds that refuse or clamp, and erases by unit.
A guard predicate naming no place and no family selects every place: `Absent` seeks the table whole and `Unchanged` the whole `changes` index, each as one range, and `rtdb-data-api` admits such a guard only to a submission bound to the database's current writer epoch under the writer's own authority, refusing any other `Unauthorized`.
An `Absent` guard whose filter's top-level conjunction requires `_units` to contain a unit seeks that unit's `units` index entries instead of the rows at its places.
An erase by unit erases each reached row whole, puts back the visible versions that carry no erased unit, and copies every erased version to `sys.held` under its hold; the erase ledger carries it to forks.
Regular expressions across SQL and XTQL run in guaranteed linear time via `rtdb-lang::regex`.
