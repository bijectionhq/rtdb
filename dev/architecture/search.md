# Search subsystem

Spec: [search.allium](../../spec/search.allium) · Lean namespace: `RTDB.Search` · Crates: `rtdb-text`, `rtdb-search`.

## Scope and invariants

`rtdb-text` owns analyzers, MATCH queries, BM25 scoring and its window bound, and the typed corpus epoch and rank-stability box.
`rtdb-search` owns SQL search claims, the row scalar and the corpus fingerprint.
A SQL claim takes the active declaration and signed document and term sections from the admitted capture.
An exact conjunction or phrase nominates versions through term intersection, and the SQL residual checks the full grammar on resolved rows.
Other bound search expressions nominate candidates from the signed document section for exact SQL evaluation.
Ordered claims use the shared BM25 kernel with the SQL row scalar's unit weights.
Document sections also nominate rows whose score is zero or null so that the ordinary SQL sort retains them.
Typed ranking uses the exact admitted corpus over signed sections as described in `index.md` (Round 27 and Wave 46 I4).
The SQL row scalar takes the document, query and optional analyzer.
Shared section repair replaces missing or damaged file sections inside the capture.
The read reports memory admission failure as a typed anomaly.
Historical and current SQL queries share the signed projection regardless of the declaration's `history` option.
