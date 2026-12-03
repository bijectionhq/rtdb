# Rust build blockers

## Multi Store delivery needs a closure-fence read at the applied head

`rust/crates/db/src/replay.rs:534` fails with E0599 because `FoldMeta` has no `require_store_closure_ready_at`.
At line 561, E0271 reports that `check_unapplied_closures` expects byte keys and receives typed `Effect` values.
`12f40f24cd` and `b173a4a68c` introduced the guarded Store history and closure paths, and `bba3c7baf5` moved the guard to the prefetched `StoreView` API.
Options are to prefetch the closure-marker ranges from the retained applied head and extract marker keys from typed suffix effects, or to carry authenticated closure-marker state in the folded head and use it for the same delivery checks.

## Multi scoped receipts need projection at their recorded cut

`rust/crates/db/src/multi.rs:647` fails with E0599 because `TransactState` has no `project_receipt` after the prefetched `ReadSet` cutover in `da844dbc01`.
`c1111bad79` introduced visible-cut receipts, and `f86a9e4386` wired them into Multi's scoped write pipeline.
Options are to project from `rtdb$batches` at the receipt's exact cut when delivering each response, as the Default serving path does, or to compute and carry the scoped projection with the admitted receipt so delivery can stay synchronous.
