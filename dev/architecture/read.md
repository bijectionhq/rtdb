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
The adapter reads typed tables: at most 64 queries answered at one cut (none reads the cut alone), each over the rows its seeks at its places read, resolved against the table's definition there.
A query naming no place and no family selects every place and seeks its table whole as one key range; `rtdb-data-api` admits it, and an every-place change-feed selection, only to a request bound to the database's current writer epoch under the writer's own authority, refusing any other `Unauthorized` (a `SealedChanges` read binds no epoch, so it never follows every place).
A query whose filter's top-level conjunction requires `_units` to contain a unit seeks that unit's `units` index entries, at every place at once, and reads by key the rows they name at its places (`rtdb_tx::typed::index::predicate_seek`).
The page returns each queried table's definition at the cut, so a client that ranks the rows a query selected finds its index's column; RTDB builds no further ranking into the adapter.
A row whose `_expires` has passed at the cut, and a version an erase masked, reads as absent.
The typed change feed (`rtdb.data.v1.Changes`) is one bidirectional stream per client process and database, served where the database's writer applies and holding the database awake while open.
Its Active Object (`rtdb_cell_api::protocol::verbs::change_feed`) holds a persistent interest index (`rtdb_cell_api::protocol::interests::InterestIndex`): the client registers and unregisters one interest at a time, each charged to the feed's memory (at most 64 MiB), and never resends the set.
After a registration or an applied advance the feed reads each interested table's touches after its own position under the table's definition at the head, only at the key ranges of its interests' explicit places (`InterestIndex::table_read`; the whole table only when an interest on it follows every place or a place family), finds the interests reading each touched row by table and place through the index, matches their filters, and pushes one page by batch, each event naming its interest's id.
A `SealedChanges` read builds the same index from its 1 to 64 interests.
`erase_status` answers whether the erase a typed submit recorded is purged: once the database's erase job covered its position, and otherwise pending with its legal deadline.
Under SHARD-v1, multi-shard reads open only at one complete version and verify each shard reader's current epoch.
