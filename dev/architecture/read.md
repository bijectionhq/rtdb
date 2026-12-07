# Read subsystem

Spec: [read.allium](../../spec/read.allium) · Lean namespace: `RTDB.Read` · Crates: `rtdb-fold-persisted`, `rtdb-query`, `rtdb-query-scan`, `rtdb-query-operators`, `rtdb-session`.

## Scope and invariants

`rtdb-fold-persisted::read` captures an immutable `ReadCapture` at one admitted cut carrying `Basis`, `CensusRegister` version and digest, and readiness verdict (`Regressed | Writable | Fresh | Replaying | AtCut`).
Any read strictly inside `(cap, marker)` of an in-place restore is refused with `Undone{marker, cap}`.
Every successful tracked read returns a sealed `QueryClaim` whose footprint is fixed by the bound query and cut regardless of the rows returned (empty windows included).
Stateless `QueryContinuation` tokens reopen the exact same basis, statement instant, query digest, and parameter digest across pages.

## Query boundary and side-index narrowing

`RTDB.Read` defines `Snapshot`, `visible`, and `names` and imports no `RTDB.Query` item; `RTDB.Query` (owned by Pass I in `proof/RTDB/Query/`) imports `RTDB.Read` to evaluate bound plans, CTEs, aggregates, `ORDER BY`, `LEFT JOIN`, `RANK_ADMITTED_COUNT`, and `ENTITY_SORT_KEY`.
Side indexes satisfy `CandidatesNarrowResolution`: candidate IIDs are a superset of visible matching rows at the cut, visibility is decided solely by cut resolution, and uncovered or damaged partitions fall back to exact scan.
`changes_many` serves stateless bounded multi-database change waits (at most 1024 entries per exchange) through the same exact-cut read port.
Under SHARD-v1, multi-shard reads open only at one complete version and verify each shard reader's current epoch.
