# Rust build blockers

## Multi Store delivery needs a closure-fence read at the applied head

`rust/crates/db/src/replay.rs:593` fails with E0599 because `FoldMeta` has no `require_store_closure_ready_at`.
At line 620, E0271 reports that `check_unapplied_closures` expects byte keys and receives typed `Effect` values.
`12f40f24cd` and `b173a4a68c` introduced the guarded Store history and closure paths, and `bba3c7baf5` moved the guard to the prefetched `StoreView` API.
Options are to prefetch the closure-marker ranges from the retained applied head and extract marker keys from typed suffix effects, or to carry authenticated closure-marker state in the folded head and use it for the same delivery checks.

## Multi scoped receipts need projection at their recorded cut

`rust/crates/db/src/multi.rs:667` fails with E0599 because `TransactState` has no `project_receipt` after the prefetched `ReadSet` cutover in `da844dbc01`.
`c1111bad79` introduced visible-cut receipts, and `f86a9e4386` wired them into Multi's scoped write pipeline.
Options are to project from `rtdb$batches` at the receipt's exact cut when delivering each response, as the Default serving path does, or to compute and carry the scoped projection with the admitted receipt so delivery can stay synchronous.

## The descendant erasure deadline test needs a keyring-era entry point

`rust/crates/index/src/fold_meta/erasure.rs:118` and line 121 fail with E0599 because `a2ee06b289` removed `FoldMeta::adopt_erase_by` when the erase job replaced ancestor notices.
`a5bbe139dd` added this test to prove that a descendant cannot raise an inherited deadline.
Options are to exercise that deadline through the issuer's erase job over descendant roots or to define a bounded ledger-level test seam that proves the recorded deadline remains fixed across coverage passes.

## Replica open needs a publication-keyring custody check

`rust/crates/replication/src/open.rs:328` fails with E0599 on `sealed_keys` and `page_keys`, and line 329 fails with E0609 on `Announce.keys`.
The associated test still constructs a generation inventory at lines 898 and 914.
`beb31f4c42` added the readiness check that each reachable sealing generation appears in the announcement, and `a2ee06b289` moved keyring identities into the units' headers.
Options are to verify reachable keyring membership as part of opening the root or to enforce it on each authenticated unit read and define which failures still prevent readiness.
