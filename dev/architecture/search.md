# Search subsystem

Spec: [search.allium](../../spec/search.allium) · Lean namespace: `RTDB.Search` · Crates: `rtdb-text`, `rtdb-search`.

## Scope and invariants

`rtdb-text` owns tokenization and analyzers (`simple`, `standard`, and language analyzers with `_stop` variants); `rtdb-search` owns MATCH `Query`, BM25 (`Scorer`, `RankScorer`, `stored_length`, the window bound `term_bound` over `Statistics::{Unit, Supplied}` in `search/src/bm25.rs`), the corpus fingerprint, and the side-index plug-in build and read ports.
The SQL `SEARCH_SCORE` row scalar uses unit statistics with an optional analyzer.
Typed ranking uses the exact admitted corpus over signed sections as described in `index.md` (Round 27 and Wave 46 I4).
The remaining SQL side-index claim accelerates the row scalar using its column and query.
Search artefacts bind an `OwnerView`, narrow candidates as a superset of visible matches (`CandidatesNarrowResolution`), decline to exact scan when uncovered or damaged, and return matches in descending relevance order.
