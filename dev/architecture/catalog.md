# Catalog subsystem

Spec: [catalog.allium](../../spec/catalog.allium) · Lean namespace: `RTDB.Catalog` · Crates: `rtdb-fold-persisted`, `rtdb-format`.

## Scope and invariants

`rtdb-fold-persisted` owns the per-table trie catalog (`nascent | live | garbage`), paged root images, and derived-artefact records keyed by `(trie, definition_generation)` with lifecycle `staged -> published -> retired`.
`rtdb-format::table_keys` validates trie keys and artefact packs and owns their typed invalid-input codes.
Every derived record binds an `OwnerView` (`trie`, `erase_watermark`) and `format_generation`; readers accept an artefact only when its `OwnerView`, format generation, and active declaration match the captured snapshot.
Artefact jobs plan strictly from captured catalog state with no wall clock or fixed-plan definition queries.
The time floor retires a definition ordinal only after it passes the definition's end, preserving exact cuts at the same timestamp as that end.
Under SHARD-v1, merging shard B into home H re-admits B's live tries under producer H while preserving producer-relative erase taint soundness.
The persisted catalog leaf records a separate immutable source version line for each file.
All catalogs of one placed database use its home catalog as the version line of files they publish.
A fork starts a new version line for its own publications and preserves the line of each referenced file.
Readmission changes the current admission producer and preserves the source version line when it keeps the original bytes.
`catalog/pages/compose.rs` owns the bounded catalog's merge fence, merge composition and birth composition.
Merge composition installs the merged tables and records the completed merge in the same catalog image.

## Segment unit filters

Flush and compaction write a Bloom filter of erased-unit digests into each signed data file descriptor.
The filter is built from the put versions in the final data pages and represents every attachment, including attachments to retained historical versions.
Compaction builds a separate filter for each output segment from the rows it writes there.
Forks keep the filter with the descriptor of the shared ancestor segment.
An absent filter supplies no negative evidence, and a hit requires exact version inspection before it contributes to a purge receipt.
The field is `rtdb.fold.catalog.Publication.File.unit_filter = 9`, encoded as the existing portable Bloom bitmap over domain-separated `UnitDigest` values.
The erasure planner uses negative results to skip data-page lookup for exact typed unit targets.
The physical pass binds a file's authenticated source line to the erase issuer through the lineage manifests' fork and declared-loss cuts.
Exact version masks compare only the shared prefix, and closed hold and image attachments keep their independent selection by digest.
Page location, index rewriting and the content audit use the same source cut.
Shared page and audit caches bind the source cut before reusing a result.


## Catalog reference section

A placed admission in the authenticated checkpoint selects the installed catalog interpreter.
The format-29 top binds the interpreter's critical section to the physical catalog space, the logical version line, the publication's physical position, and its version frontier.
The section supplies owner roots and table mask references to the common walks.
A table page names its ordinary leaf pages, and its mask associations come from the authenticated section.
Never-placed checkpoints retain format 27 and its positional encoding.
Readers refuse old placed format 27 and format 28 before using their graph.
