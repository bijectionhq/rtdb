# Catalog subsystem

Spec: [catalog.allium](../../spec/catalog.allium) · Lean namespace: `RTDB.Catalog` · Crates: `rtdb-catalog`, `rtdb-fold-persisted`, `rtdb-format`.

## Scope and invariants

`rtdb-catalog` owns table publication and file lifetimes.
The scan catalog projects the live descriptors of each table at the captured cut.
A retry can need lifetimes that no longer appear in this projection.
After A is replaced by B and B by C, retrying A to B can still return `AlreadyApplied`.
Once `Removed` forgets A, the same retry encounters `InputNotLive` while C is still the sole live file.
The bounded name check cannot authenticate a changed descriptor, settle an erase or authorize `Removed`.
Each descriptor names its data, metadata and derived objects explicitly.
`rtdb-fold-persisted` owns the paged root images.
`rtdb-format::table_keys` validates trie keys and artefact packs and owns their typed invalid-input codes.
Every derived record binds an `OwnerView` (`trie`, `erase_watermark`) and `format_generation`; readers accept an artefact only when its `OwnerView`, format generation, and active declaration match the captured snapshot.
Artefact jobs plan strictly from captured catalog state with no wall clock or fixed-plan definition queries.
The time floor retires a definition ordinal only after it passes the definition's end, preserving exact cuts at the same timestamp as that end.

The persisted catalog leaf records a separate immutable source version line for each file.
A fork starts a new version line for its own publications and preserves the line of each referenced file.
Readmission changes the current admission producer and preserves the source version line when it keeps the original bytes.
`catalog/pages/compose.rs` owns the bounded catalog's merge fence, merge composition and birth composition.
Merge composition installs the merged tables and records the completed merge in the same catalog image.

## Reopening after a takeover

`SeatLifecycle::open_writer` selects the physical cut and `Committed::from_cold` opens its catalog.
The stream offset maps positions to versions.
The transaction predecessor comes from the frozen head, even when controls have advanced the version further.
`Committed::read_through` consumes every remaining position in order.
`folded_into_opened_root` suppresses a file effect already present in the authenticated image while the corresponding record still advances order.
The opening publication itself also consumes its position.
An interrupted put can leave a protected replay source without a register winner.
The post-retirement argument requires the applied publication and the winning catalog.

In `RTDB.System.Multi.Restart` the first root through position 3 covers version 43.
In the alternate history a sibling at position 4 lands while the upload through 2 is pending.
Reopening that upload after the lost reply keeps the sibling at version 44.
The next boundary covers position 11 and version 51, but only the sibling's batch and receipt are newly dirty.
The terminal decisions at versions 52 and 56 answer the same request at the same recorded time.
Each history retains its own version, receipt and packet evidence.

The reader decodes the retained data and receipt pages and the surviving authenticated suffix.
A missing required page blocks that read.
A separately served public opening authenticates a position and commitment without supplying a request or restoring erased material.
Pre-warmed reuse requires the same observed masking frontier, compatible depth and a verified tip above the opening.
Across openings it also requires the exact applied journal publication and empty inherited debt on both sides.
Otherwise the writer hydrates the selected root afresh.
Either route uses the member's current marked ledger for inherited work and a separate disclosure check for returned evidence.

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

## Unit segment index

`rtdb-catalog::UnitSegmentIndex` inverts the files' exact unit sets: each unit fingerprint maps to a `SegmentSet`, one `rtdb-format::segment_bitmap::UnitSegmentBitmap` of data-object sequence numbers per object space.
The bitmap is a canonical sequence of 64-bit literal words and fills of full words with a deterministic wire form, so sparse and dense segment ranges both stay compact.
`rtdb-maintenance`'s removal pass is the index's one owner: it registers each live file once under its descriptor's `SegmentEvidence`, retires the files compaction replaced, and resolves each due unit to exactly the segments holding it.
A file whose exact set it cannot read keeps its Bloom filter as `FailSafe` evidence.
Closing a unit never touches the index.


## Catalog reference section

The authenticated checkpoint is refused when it requires a retired catalog interpreter.
The format-29 top binds the interpreter's critical section to the physical catalog space, the logical version line, the publication's physical position, and its version frontier.
The section supplies owner roots and table mask references to the common walks.
A table page names its ordinary leaf pages, and its mask associations come from the authenticated section.
The writer retains format 27 and its positional encoding.
Readers refuse retired placed variants of format 27, format 28 and format 29 before using their graph.

## Hierarchical cold manifests

Aged historical `r<date>` runs (level > 0) offload out of the hot `TrieCatalog` into immutable copy-on-write `ColdManifest` objects (`rtdb-catalog::cold_manifest`, canonical `RCM1` wire form, up to 256 `ColdRunEntry` entries per manifest).
Each `ColdRunEntry` addresses `.parquet`, `.arrow`, or content-addressed data keys beside its metadata key, optional compartment `UnitDigest`, IID prefix bounds, and `erase_settled_through` watermark.
A run carries no page overlay of its own: it reads through its source descriptor's view, and an erase that reaches it publishes lineage successors, never a manifest edit (`rtdb.cold-manifest.v3`).
Each table retains only a compact `ColdArchiveRoot` of `ColdManifestSummary` records inside `IndexHead` / `DbHead` (`ColdArchiveIndex`, checkpointed lazily on the sealed schema page when non-empty) and mirrored onto `TrieCatalog`.
The worker builds a candidate in `TrieCatalog`.
The ordered `PublishRecord` binds the immutable name, canonical manifest bytes, database, table, planning root, base, frontier, inputs and ledger mark.
The catalog checks each original descriptor and admission before retiring the exact input set.
The head fold adds the derived summary to the same successor, including SHA-256 over the canonical bytes.
Only live admission consults the planning ledger and checks the immutable upload.
Replay folds the ordered bytes even if storage later loses the manifest.
A read checks the loaded manifest against the entire summary before using a run.
After scoped successor resolution the full metadata reader opens the selected sealed object by digest and length.
A missing dependency blocks that observation while the receipt fold and retirement remain in force.
An opened pending root can skip this event only with both the exact summary and the input lifetimes closed at that version.
The selector budgets 512 KiB for runs including source descriptors and overlays, and planning limits table names and ledger entries to 256 KiB.
The encoded publication is capped at 1 MiB before framing, leaving room under the 4 MiB append bound even without compression.
A cold manifest's successor (`PublishRecord::cold_successor`, wire `Publication.cold_successor`) carries one manifest of the archive, its planning root, a fresh successor key and exactly one `ColdSuccession`, and no other change.
`ColdSuccession::Sections` records one index section outcome per run that owed it (`ColdManifest::with_index_backfills`): every run, bound, source and erase settlement stays, and each named run's descriptor records its backfill, so a cold run's sections are read from its descriptor exactly as a hot file's are.
`ColdSuccession::EraseSettled` carries a `ColdEraseSettlement`, the record that waits for the erase job's evidence (`ColdManifest::with_erase_settled_through`): every run is settled through the table's latest erase and nothing else changes (`spec/erasure.allium` `SettleColdErasure`).
`TableCat` changes no live file for either; it applies a settlement only through exactly the table's latest erase, and a sections successor only over a settled manifest.
The head fold replaces the summary after `HeadState::check_cold_successor` confirms the predecessor summary is its archive's own and no restore follows the planning root.
No publication returns a cold run to the hot catalog.
`ColdArchiveIndex` admits a root only through validating constructors, its checkpoint decode included, so attaching a head's archives to a snapshot cannot fail on a restored or imported checkpoint.
Zero-copy forks (`ForkEdge`) inherit `ColdArchiveRoot` pointers directly without copying cold manifests or runs, and `ForkCap` clips inherited cold runs identically to hot runs.
In `rtdb-fold-persisted::persisted::cold_manifests`, present-time OLTP reads skip cold archives completely in memory whenever `max_recency < warm_floor`, while historical `AS OF T` and `[T1, T2]` reads prune summaries in memory and load only overlapping `ColdManifest` objects through `BufferPool`.
