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
Merge composition installs the merged tables and records the completed merge in the same candidate image.

### Movement before publication

The SHARD-v2 R57 cell split and R60 P1 §3 mask calculations remain passive catalog operations.
The retired interpreter boundary in [Read](read.md) still excludes distributed serving.
`split_candidate` borrows the frozen source, shares file descriptors and version line, clears the receiver's pruning frontiers and derives the two census filters from one interval.
The half-open residuals and interval must cover the entire 64-bit domain in order.
An allocation shared by the opposite sides distinguishes concurrent attempts even at equal cuts and with equal receiver names.
It proves common origin only within this process.
It cannot attest independently evolved tails or survive restart.

`with_pending_merge` derives the only returning mask from Home's side.
`compose_merge` requires the same split, aligned predecessor and consecutive Place and adoption versions.
It visits the union of catalog tables, refuses conflicting retirement or placement, and examines live file lifetimes and mask stamps before composing.
A stale Home listing at a moved cell is removed before the giver contributes its masked portion.
Matching adoption coordinates return the already composed image without inspecting a new payload or granting it authority.
The file calculation preserves a unique source contribution when one exists.
Distinct live versions in one cell need not be unique files.

`require_stationary` guards read capture, filtered projection, birth and top-page publication.
Losing either side, failing a leaf load, accepting a candidate, or losing the caller's reply leaves the held source intact.
A child cannot turn missing siblings into Home by supplying a shorter owner list.
Restore rejects an alien top version line before opening dependencies, while inherited file lines remain intact.
Only an independently admitted source checkpoint and ordered suffix can reopen after interruption.
The existing reader, retention, mask and custody rules still apply.
No durable ownership publisher, old-reader discharge or physical retirement follows from local composition.

The movement guard takes constant time.
The split retains one range allocation plus the two catalog views and census projections.
Clearing pruning state scans table slots and partitioning census rows visits both projections.
Composition visits all tables and live files, with ordered lookups, existing mask operations and resident leaf storage.
No attempt budget, settlement bound or progress promise applies to distributed placement.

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
The writer writes format 30, positionally encoded.
The top page holds register entries up to 64 KiB inline and names one or more children for a larger entry.
Every child starts with the eight-byte little-endian length of its payload.
Each payload occupies 256 KiB except for a possibly shorter nonempty last payload.
A sole child must exceed the inline bound.
Installation checks these extents and delta validation checks each supplied child at its recorded slot.
The stored child objects cost exactly the entry length plus eight bytes per child, excluding parent references and storage envelopes.
The partition makes it possible to rename a child on a fork and regenerate the exact bytes that its digest covers.

A catalog page name carries a 62-bit ordinal under tag `10`.
The tag `11` is reserved for the top page at a publication cut.
The top page records the catalog's own position and not that cut, so one image published at two cuts has one digest and two names.
Within a catalog space a root is therefore identified by its cut and digest together.
The top page's local counter counts allocated names, so a full namespace has a legal count of 2^62.
Moving a prepared delta advances that counter and every local child in the delta by the same amount.
The move preserves earlier local references, foreign addresses and the order of every local dependency.
A moved sketch needs a new seal.
A replica without its plaintext may adopt the new seal from a matching root but cannot publish it.
A move can fill the namespace exactly but fails before changing any page if the new count exceeds capacity.
Both writing and decoding the top check that every direct child has a leaf name, strictly below this counter if local.
Pages retained from the parent of a fork keep their own space.
Reincarnation resets the counter only on a distinct child identity.
A projection rebuilding the catalog keeps the version line and starts from at least the source counter.
Before an upload, the unit store registers the physical name in a permanent admission record.
That name remains spent when a send stops early or a later retirement clears its bytes.
The [projection](../../rust/crates/writer/src/pipeline/fork.rs) visits these records in the destination catalog directory whenever its source has a slot left.
A full source count covers every possible destination reservation and needs no request.
A count above capacity refuses before listing.
The next count is the greater of the source count and one past the largest observed child ordinal.
The [catalog address codec](../../rust/crates/fold-persisted/src/catalog/pages/address.rs) builds one directory for publication, collection, disposal and admission recovery.
This directory occupies 72 bytes including the 64 lowercase digits of the space.
Only a slash followed by exactly sixteen lowercase hexadecimal digits identifies a direct sequence in that directory.
A child key occupies 89 bytes, a top key with its opaque name occupies 154 and a census snapshot key occupies 144.
The latter two forms reserve no child ordinal.
The encoder writes ASCII directly into a string reserved for the exact byte count.
The directory and object key enter the same path validation used by register lookup.
The cursor advances on the raw bytes of each observed key without constructing a suffix object.
Every subsequent allocation in that space emits a name outside the listing, regardless of entry order or repetition.
A stable, complete listing covers every previous attempt.
A concurrent creator can still win after discovery, in which case conflicting bytes fail the immutable create.
A [root write](../../rust/crates/fold-persisted/src/catalog/roots.rs) may move a delta only after a validated closed or settled admission refuses the physical name.
The first such refusal triggers one scan in the destination catalog directory unless the source counter is full.
Write b and e for the start and end of the original interval, a for the end of the most recent preparation, and h for the observed cursor.
For a nonempty interval, the least replacement starts at max(a, h) and has width e − b.
A top-only publication chooses max(a + 1, h) because the counter must change for the top bytes to change.
Neither case consumes any part of the preceding preparation, including its unwritten suffix.
A move always starts from the original image, avoiding repeated translation of earlier references.
The same scan counts all n rows, including opaque top names that reveal no child ordinal.
The [retry bound](../../verification/rtdb/RTDB/Reclaim/CatalogRetry.lean) gives at most n extra attempts and at most one per available counter increment.
At width w and original base b, reaching retry k requires b + k × max(1, w) + w slots.
A high observed reservation can require more.
An inventory of n closed top keys with no higher child reservations can force all n retries even when w = 0.
The [physical transition](../../rust/crates/fold-persisted/src/catalog/readback.rs) consumes one row only when it authorizes a move.
When no moves fit, physical exhaustion takes precedence over an empty retry budget.
With space left, a refusal beyond the budget returns the original error.
On a stable, complete listing with distinct physical keys for distinct top images, every permanent refusal consumes a different listed name.
A new concurrent reservation may instead cause a bounded refusal.
An unobserved, longer competing preparation can still race for a future name.
The writer rechecks its publication basis before ordering, and a conflicting immutable winner stops the attempt.
[Replay](../../rust/crates/tx/src/replay.rs) reconstructs the checkpoint once before installing it.
The normal case reproduces the two digests locally.
If a page move or missing sketch digest requires storage, a single authenticated top supplies the counter and the sketch references.
The [candidate](../../rust/crates/fold-persisted/src/catalog/pages/root.rs) accepts either the original counter or a positive translation disjoint from the original interval.
This identifies exactly the translations the writer could choose for some observed cursor.
It does not attest what the writer actually listed.
The checkpoint must reproduce both the root digest and the fold digest before any change to the installed catalog.
A re-publication verifies the previous facts against the installed image without allocating a new one.
A failed attempt leaves the previous catalog, replay position and allocation cursor unchanged.
The [admission fold](../../rust/crates/unit-store/src/retirement.rs) owns the provisional cursor until an explicit final page.
A failed inventory read drops the cursor and aborts before the first projected file.
Once a listing starts, recovery examines all n admission names and requests all p pages, even if it observes the last ordinal early.
This preserves failures from the entire listing.
The [adaptive scan bound](../../verification/rtdb/RTDB/Reclaim/CatalogInventory.lean) explains why an unobserved cell can change the cursor whenever the current count is below that cell's ceiling.
Independent cells with only the namespace limit as a bound force a full scan on every run with room left.
A successful scan retains one page at a time, the cursor and up to p - 1 distinct continuation tokens for cycle detection.
Replay and a flush that encounters no terminal admission use the catalog counter without this inventory read.
In particular, a writerless recovery cannot issue a child key still held by its source root.
Each table or census directory checks the leaf tag on every reference and a strictly smaller sequence in its own space.
The strict order passes the local counter bound down a path of any depth.
A delta writes only local page references in the half-open interval between the base and result counters.
The allocator refuses a further reservation on the full image without moving the counter.
A first publication allocates the table once, after its leaves, so a new registry plus one unmasked leaf and table consumes three ordinals.
A failed registry change, event, fork localization or checkpoint discards the private candidate image.
The resident fold reports `PageSpaceExhausted`, which loaded replay propagates as a resource error before deciding whether the event changed the catalog.

The [catalog page walk](../../rust/crates/fold-persisted/src/catalog/pages/walk.rs) holds one stack of pending references with their traversal roles.
The root is emitted first, followed by terminal references, the census subtree and tables in registry order.
Each table contributes its own reference before any leaves.
A census task carries the number of row key bytes left, starting at 32.
Every branch consumes one byte, even when it points into an inherited space.
A branch at depth 32 fails publication, installation and streaming before the child is visited.
The full walk schedules every direct child slot in the publication graph.
The file-index walk skips sketch slots while retaining every other reference, including a page that appears in both roles.
Readers refuse every format but 30, and a format 30 page that names retired placed references, before using its graph.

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
The writer appends it only after it found the successor manifest at its key and compared it with the record, as for an offload (`InStore::find`).
The head fold replaces the summary after `HeadState::check_cold_successor` confirms the predecessor summary is its archive's own and no restore follows the planning root.
No publication returns a cold run to the hot catalog.
`ColdArchiveIndex` admits a root only through validating constructors, its checkpoint decode included, so attaching a head's archives to a snapshot cannot fail on a restored or imported checkpoint.
Zero-copy forks (`ForkEdge`) inherit `ColdArchiveRoot` pointers directly without copying cold manifests or runs, and `ForkCap` clips inherited cold runs identically to hot runs.
In `rtdb-fold-persisted::persisted::cold_manifests`, present-time OLTP reads skip cold archives completely in memory whenever `max_recency < warm_floor`, while historical `AS OF T` and `[T1, T2]` reads prune summaries in memory and load only overlapping `ColdManifest` objects through `BufferPool`.
A read over a window of valid time also opens an archived run below its floor when that run may hold a newer version that a shown row starts after (`Reader::read_starts`).
