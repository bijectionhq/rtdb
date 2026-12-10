# Search subsystem

Spec: [search.allium](../../spec/search.allium) · Lean namespace: `RTDB.Search` · Crates: `rtdb-text`, `rtdb-search`.

## Scope and invariants

`rtdb-text` owns analyzers, MATCH queries, BM25 scoring and its window bound, and the typed corpus epoch and rank-stability box.
`rtdb-search` owns the SQL side-index plug-in, its file format and the corpus fingerprint.
The SQL `SEARCH_SCORE` row scalar uses unit statistics with an optional analyzer.
Typed ranking uses the exact admitted corpus over signed sections as described in `index.md` (Round 27 and Wave 46 I4).
The remaining SQL side-index claim accelerates the row scalar using its column and query.
Search artefacts bind an `OwnerView`, narrow candidates as a superset of visible matches (`CandidatesNarrowResolution`), decline to exact scan when uncovered or damaged, and return matches in descending relevance order.
