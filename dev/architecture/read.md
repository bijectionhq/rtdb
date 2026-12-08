# Read subsystem

Spec: [read.allium](../../spec/read.allium) · Lean namespace: `RTDB.Read` · Crates: `rtdb-fold-persisted`, `rtdb-query`, `rtdb-query-scan`, `rtdb-query-operators`, `rtdb-session`.

## Scope and invariants

`rtdb-fold-persisted::read` captures an immutable `ReadCapture` at one admitted cut carrying `Basis`, `CensusRegister` version and digest, and readiness verdict (`Regressed | Writable | Fresh | Replaying | AtCut`).
A statement reads a `rtdb-query::capture::ReadCapture`: `Committed`, a default database present by construction beside any others, or `Overlaid`, exactly one database read with a writer suffix or a transaction's own writes (a session's read-write transaction holds one as its `TransactionCapture`).
Index-time resolution reads through `CatalogSnapshot::overlaid`, which resolves tables only within its one database by construction, so no transaction-scope check remains.
A statement's `QueryContext` takes the host's execution ports (entropy, monotonic and wall clocks, scan indexes, side indexes) as one `QueryHost` value when it is built (`QueryContext::hosted`; `QueryContext::new` is the detached host), and no builder sets one afterwards.
A statement's context also takes one `Observation` when it is built (execution observer, tracer and span parent, application name, CPU budget): every statement a node serves, wire reads included, is observed through the node's configured observer and tracer, and `Observation::unobserved` stands only where none is configured.
It takes one `ReadSettings` value when it is built too (statement clock, time zone, system-time cap, snapshot token, reader scope, delivery guard), resolved by the session from the statement's basis, and every context holds its plaintext delivery scope from construction; a statement's own `SETTING` clause, known only once the statement is bound against the context's catalog, settles the context in one step (`QueryContext::settled` with the session-resolved `StatementSettings`).
Any read strictly inside `(cap, marker)` of an in-place restore is refused with `Undone{marker, cap}`.
Every successful tracked read returns a sealed `QueryClaim` whose footprint is fixed by the bound query and cut regardless of the rows returned (empty windows included).
Stateless `QueryContinuation` tokens reopen the exact same basis, statement instant, query digest, and parameter digest across pages.

## Query boundary and side-index narrowing

`RTDB.Read` defines `Snapshot`, `visible`, and `names` and imports no `RTDB.Query` item; `RTDB.Query` (owned by Pass I in `proof/RTDB/Query/`) imports `RTDB.Read` to evaluate bound plans, CTEs, aggregates, `ORDER BY`, `LEFT JOIN`, `RANK_ADMITTED_COUNT`, and `ENTITY_SORT_KEY`.
Side indexes satisfy `CandidatesNarrowResolution`: candidate IIDs are a superset of visible matching rows at the cut, visibility is decided solely by cut resolution, and uncovered or damaged partitions fall back to exact scan.
The adapter reads typed tables: at most 64 queries answered at one cut (none reads the cut alone), each over its table read whole, its rows resolved against the table's definition there.
The page returns each queried table's definition at the cut, so a client that ranks the rows a query selected finds its index's column; RTDB builds no further ranking into the adapter.
A row whose `_expires` has passed at the cut, and a version an erase masked, reads as absent.
The typed change feed delivers each selected table's row changes by batch under the table's definition at the head, matched against each selection's places and filter.
`erase_status` answers whether the erase a typed submit recorded is purged: once the database's erase job covered its position, and otherwise pending with its legal deadline.
Under SHARD-v1, multi-shard reads open only at one complete version and verify each shard reader's current epoch.
