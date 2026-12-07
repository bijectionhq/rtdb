# Ordered-index subsystem

Spec: [ordered-index.allium](../../spec/ordered-index.allium) · Lean namespace: `RTDB.OrderedIndex` · Crates: `rtdb-ordered-index`.

## Scope and invariants

`rtdb-ordered-index` stores one self-contained Format 16 packed CowTree object per owner trie, encoding unresolved `(key_atoms..., iid, system_from, valid_from, valid_to)` entries through the order-preserving `KeyCodec`.
Every page read passes through the node's `BufferPool` (`Residency`) and verifies page length and SHA-256 digest via `rtdb-format::cow_page::decode_referenced`.
Readers accept a section only when `format_generation == 16`, `definition_version`, `owner_view`, and `spec_digest` match; otherwise they return `Decline::NotCovered` or `Decline::Damaged` (triggering incident reporting and `DerivedLane` repair).
Readers emit `ClaimShape::Narrow` IID sets or `ClaimShape::Ordered` `(Iid, OrderBound)` streams for `BoundMerge` and `SortLimit`, with rank-cutoff stopping over `OrderBound` and `(order key, iid)` in `rtdb-query-operators::sort` and `rtdb-value::order`.
