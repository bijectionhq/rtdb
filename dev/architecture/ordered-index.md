# Ordered-index subsystem

Spec: [ordered-index.allium](../../spec/ordered-index.allium) · Lean namespace: `RTDB.OrderedIndex` · Crates: `rtdb-ordered-index`.

## Scope and invariants

`rtdb-ordered-index` stores one self-contained Format 16 packed CowTree object per owner trie, encoding unresolved `(key_atoms..., iid, system_from, valid_from, valid_to)` entries through `rtdb-format::ordered_index_key::KeyCodec`.
Every page read passes through the node's residency `BufferPool` and verifies page length and SHA-256 digest via `rtdb-format::cow_page::decode_referenced`.
Readers accept a section only when `format_generation == 16`, `definition_version`, `owner_view`, and `spec_digest` match; otherwise they return `Decline::NotCovered`, or `Decline::Damaged` naming the artefact (the host policy records an incident and posts the artefact to the `DerivedRepairs` mailbox the derived builds drain).
Readers emit `ClaimShape::Narrow` IID sets or `ClaimShape::Ordered` `(Iid, OrderBound)` streams for `BoundMerge` and `SortLimit`, with rank-cutoff stopping over `OrderBound` and `(order key, iid)` in `rtdb-query-operators::sort` and `rtdb-value::order`.

## Boundaries

`rtdb-ordered-index` holds no object store, file system or async runtime, and depends on neither `rtdb-store` nor `tokio`; both edges are forbidden edges in [README.md](README.md#forbidden-edges).
Its build lane reads an owner trie's event file and stores a built section only through the `SectionFiles` port, which the host opens per database through `SectionStorage`.
`rtdb-host`'s `StoredSections` implements those ports over each database's object store and the node's artefact stager, and `MemorySectionFiles`, beside the ports, implements them in memory.
Section pages are read through a `CowTree` `PageReader`: the node's residency on the read path, or the packed bytes themselves.
Cancellation arrives as the `tokio-util` token the host's build and read ports already carry; the crate never awaits a runtime primitive.
