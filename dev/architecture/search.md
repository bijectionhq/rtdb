# Search subsystem

Spec: [search.allium](../../spec/search.allium) · Lean namespace: `RTDB.Search` · Crates: `rtdb-text`, `rtdb-search`.

## Scope and invariants

`rtdb-text` owns tokenization and analyzers (`simple`, `standard`, and language analyzers with `_stop` variants); `rtdb-search` owns MATCH `Query`, BM25 (`Scorer`, `RankScorer`, `stored_length`, the window bound `term_bound` over `Statistics::{Unit, Supplied}` in `search/src/bm25.rs`), the corpus fingerprint, and the side-index plug-in build and read ports.
Every score's statistics come strictly from `SEARCH_SCORE`'s arguments (`StatisticsFromArguments`, cross-pass X3): unit statistics for the two-argument form and caller-supplied statistics for the five-argument form, with no corpus, artefact, receipt, partition, cut, or live state contributing a count.
Search artefacts bind an `OwnerView`, narrow candidates as a superset of visible matches (`CandidatesNarrowResolution`), decline to exact scan when uncovered or damaged, and return matches in descending relevance order.
