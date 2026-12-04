# Proof queue

The owner's division of labour (2026-12-04): Codex agents implement the proofs; Claude lanes write only source, specs and tests.
A source lane that changes code a proof mounts records the obligation here instead of editing the proof, and keeps only the mechanical `area.json` path re-points the pre-push binding check needs.
Proof agents take an item, write the proof change, land it on `main`, and mark the item with its commit.
Nothing is run until the final pass: each item's checker command goes in the commit's `Verify:` trailer and in `VERIFY-DEBT.md`.

Each item names the source commit, what changed, and the obligation.

## Open

- [ ] **Catalog per-file taints** (w5-custidx, pending): revocation taints only files whose `CustodyIndex` may hold the group.
  Adjust the verified catalog kernel's taint obligation from per-table-by-admission-position to per-file; keep the old per-table taint as the proved baseline in the area's mutation controls.
- [ ] **Custody index never a subset** (`e7e5096913`): `CustodyIndex` lists every group a file's rows name, or `Any`; a table's index is the join of its live files'.
  Prove `CustodyIndexNeverASubset` (trie-cat.allium) over `MetadataBuilder` and the catalog join.
- [ ] **FoldMeta sub-folds** (wave 1, pending): `FoldMeta` becomes a product of `Lineage`, `Custody`, `Retention`, `Erasure`, `StoreFence` and `Head` sub-folds.
  Split the Verus `fold` area along the sub-folds, one obligation set each.
- [ ] **CellLifecycle decisions** (wave 2 multi, pending): lifecycle decisions become pure functions in the cell crate.
  Re-mount the lifecycle obligations on the pure decisions.
- [ ] **Placement token** (`0d3ec78b01`): `PlacementToken::continues` admits only its own head `(database, version, segment)` or a `SameWriterRoll` to a later version of the same database.
  Model it (Verus or TLA) and prove no head CAS but a same-writer roll continues a token.
- [ ] **Owed key destroys** (`538d2899b2`, `adee66a136`, `2dab06fb12`): a create-only `custody-due` record keyed by the key; destroy takes `MaskedThrough`; no disposal removes a lineage while a due record remains.
  Prove `OwedDestroysOutliveNoLineage` (gc.allium) and that no reader meets a destroyed key before a revocation explains it (TLA in `verification/multi`).
- [ ] **Erase applies once** (`15c90516d1`, `65a2b858f1`): attempt record before transact; a retry without receipt erases only on proof that no attempt committed; `key_expired` otherwise, and re-issue under a new key is harmless.
  Model the retry protocol and prove at-most-once commit per key and eventual erase under re-issue.
- [ ] **Predicate erase with forks and ERASE-INFLIGHT** (w5-perase, pending): predicate sealed under a per-erase key; descendants masked; in-flight work past `T_INFLIGHT` refused.
  Extend the erasure TLA/Lean laws (ER-n in `verification/kernel/6-erasure.md`) to predicates and the in-flight bound.
- [ ] **External sources exactly-once** (SOURCES-v1, in progress): cursor in the fold, batch rows and cursor in one record, trim-not-refuse, replay filtered by erase-time cursors.
  Prove exactly-once ingest and no resurrection of erased rows across crash, park, roll, failover, fork and restore.
- [ ] **Per-page erase patch** (`59a5cb1a52`, `7c53d66c1f`; wiring pending): a patched page re-encodes to erase slots with its leaf rebuilt; successors per page.
  Prove reads at every cut are unchanged by a patch and that no erased value survives in data, stats, blooms or bounds.
- [ ] **Areas retired by the non-Multi deletion** (SOURCES-v1 step 5, pending): delete or re-point every area that mounts `replication` intake, the classic logs or native v1.

## Done
