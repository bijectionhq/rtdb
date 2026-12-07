# Catalog subsystem

Spec: [catalog.allium](../../spec/catalog.allium) · Lean namespace: `RTDB.Catalog` · Crates: `rtdb-fold-persisted`, `rtdb-format`.

## Scope and invariants

`rtdb-fold-persisted` owns the per-table trie catalog (`nascent | live | garbage`), paged root images, and derived-artefact records keyed by `(trie, definition_generation)` with lifecycle `staged -> published -> retired`.
Every derived record binds an `OwnerView` (`trie`, `erase_watermark`) and `format_generation`; readers accept an artefact only when its `OwnerView`, format generation, and active declaration match the captured snapshot.
Artefact jobs plan strictly from captured catalog state with no wall clock or fixed-plan definition queries.
Under SHARD-v1, merging shard B into home H re-admits B's live tries under producer H while preserving producer-relative erase taint soundness.
