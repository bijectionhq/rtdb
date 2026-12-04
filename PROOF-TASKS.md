# Proof tasks

Codex agents implement the proofs; Claude lanes write source, specs and tests only (owner, 2026-12-04, PROOFS-v1).
A source lane that changes code a proof mounts appends a task here instead of editing Verus, Lean or TLA, and keeps only the mechanical `area.json` path re-points the pre-push binding check needs.
No prover runs until the final pass: a written task names its checker command in the commit's `Verify:` trailer and in `VERIFY-DEBT.md`.
`status:` is `todo`, `claimed`, or `written <sha>`.

## P1 Catalog per-file custody taint
- status: todo (source change pending in lane w5-custidx)
- files: the verified catalog kernel's taint (`rust/crates/index/src/catalog/taint.rs` and the Verus area that mounts it; find via `verification/rtdb/*/area.json`)
- obligation: a revocation of group g taints exactly the files whose `CustodyIndex` may hold g (`Any` included), and never a file that holds a row of g outside that set.
- maps-to: `dev/doc/trie-cat.allium` `CustodyIndexNeverASubset`; `dev/doc/db.allium` revocation paragraph
- mutation-controls: keep the old per-table-by-admission-position taint as the proved baseline; mutate the selection to drop an `Any` file and to drop one listed file — both must fail.

## P2 CustodyIndexNeverASubset
- status: todo
- files: `rust/crates/format/src/custody_index.rs`, `MetadataBuilder` (format), the catalog join in `rust/crates/index/src/catalog/pages.rs` (`e7e5096913`)
- obligation: a file's `CustodyIndex` lists every custody group its rows name, or is `Any`; past 64 groups it is `Any`; a missing index reads as `Any`; a table's index is the join of its live files' indexes.
- maps-to: `dev/doc/trie-cat.allium` `CustodyIndexNeverASubset`, rule `RecordCustodyIndex`
- mutation-controls: cap without widening to `Any`; join that drops a file; missing index read as empty.

## P3 PlacementToken::continues
- status: todo
- files: `rust/crates/node` catalog placement (`PlacementToken`, `PlacementAt`, `PlacementOrigin::SameWriterRoll`) (`0d3ec78b01`)
- obligation: a token minted at `(database, version, segment)` continues only at that head, or through `SameWriterRoll` to a later version of the same database; every other head CAS (wake, failover, handoff, move, restore, End, declared loss) places afresh.
- maps-to: `allium/rtdb-multi.allium` `NativeSqlCheckpointReads`
- mutation-controls: accept an equal segment at another version; accept a roll to another database; accept a roll to an earlier version.

## P4 OwedDestroysOutliveNoLineage and destroy ordering
- status: todo
- files: `collection/custody-due` record writer and executor, `erase_ledger::MaskedThrough`, the key-home destroy (`538d2899b2`, `adee66a136`, `2dab06fb12`)
- obligation: no disposal removes a lineage's domain while an unexecuted custody-due record remains; a destroy executes only once its revocation is durable and the origin's masking mark covers it; hence no reader meets a destroyed key before a revocation explains it, and a missing key with no revocation or erase still Faults.
- maps-to: `dev/doc/gc.allium` `OwedDestroysOutliveNoLineage`; the missing-key law (`explain_missing_key`, 161289a7b1)
- mutation-controls: destroy before the mark advances; disposal ignoring a due record; revocation acked before the due record is written.

## P5 TypedRange ordering
- status: todo
- files: `rust/crates/types/src/id.rs` (`EntityId::handle_bytes`, `TypedRange`) (`95e4f65e05`)
- obligation: for all ids a, b: `handle_bytes(a) < handle_bytes(b)` iff `a < b` under `EntityId`'s derived `Ord`; `TypedRange::contains` equals membership in the half-open interval; `between` refuses endpoints of different variants.
- maps-to: the `TypedRange` doc comment
- mutation-controls: integer encoding without the sign flip; little-endian integers; a length prefix on strings.

## P6 Erase applies at most once per key, and re-issue is safe
- status: todo
- files: the adapter erase path in db (`erase-ledger/attempts`, frame records) (`15c90516d1`, `65a2b858f1`)
- obligation: under one retry key at most one erase commits; a retry with no receipt erases only when no attempt under the key committed, else refuses `key_expired`; re-issuing under a new key always ends with the rows erased.
- maps-to: `dev/doc/tx.allium` erase receipts
- mutation-controls: retry without the attempt record check; attempt record written after transact.

## P7 Area rebinds owed by the crate-graph waves
- status: todo (ongoing)
- files: every `verification/rtdb/*/area.json` whose mounts the wave-1 and wave-2 moves touched beyond a path re-point: the `fold` area against the FoldMeta sub-folds; the lifecycle areas against `CellLifecycle`'s pure decisions; areas mounting `rtdb-db` modules now in the writer, erasure and log crates.
- obligation: each area's obligations hold over the moved code, split along the new boundaries where the code split.
- maps-to: `dev/doc/crate-graph-target.md`
- mutation-controls: each area keeps its existing controls, re-pointed.

## P8 Later, when their source lands
- status: todo (blocked on source)
- Predicate erase with forks and ERASE-INFLIGHT (w5-perase): extend the ER-n laws in `verification/kernel/6-erasure.md`.
- External sources exactly-once (SOURCES-v1): exactly-once ingest and no resurrection across crash, park, roll, failover, fork and restore.
- Per-page erase patch (`59a5cb1a52`, `7c53d66c1f`, wiring pending): reads unchanged at every cut; no erased value in data, stats, blooms or bounds.
- Areas retired by the non-Multi deletion: delete or re-point every area mounting replication intake, the classic logs or native v1.
