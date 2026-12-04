# Per-page erase patching

Status: design verified against the code at `915d0341d5`, functional core landed (`rtdb_format::page_patch`), wiring not yet landed.
The specs carry the target in sections marked as running ahead of the code (`rtdb-multi.allium` `EraseCoversTheIssuerAndItsDescendants`, `db.allium`, `gc.allium`, `trie-cat.allium`).

## What the erase job does today

The job lives in `rust/crates/db/src/domain/erasure.rs` (wave 2 moves it into the erasure crate).
For each file a footprint reaches it runs a successor compaction job, writes one CBOR patch object holding the replacement descriptor, and records one `Successor` on page 0 of the original's data object, scoped to the issuer.
In the same keyring swap it punctures whole (`Puncture::Whole`) every object of the original that no root outside the issuer's subtree reaches: data, metadata and every artefact.
A reader follows the successor through `LineageSuccessors::follow`, which scans every page of the data object for the nearest scope and swaps in the whole replacement descriptor.
`Puncture::Pages` exists in `storage/src/sealing/keyrings.rs` and nothing builds it.
So erasing one row rewrites the whole file and its metadata, and destroys every page of the original for the subtree.

## Findings that refine the brief

* A data file's pages are its Arrow IPC blocks, and each block is exactly one unit page and one keyring leaf (`storage/src/sealing/unit.rs` `a_columnar_files_pages_are_its_units_pages_and_a_page_reads_alone`).
  A trie leaf's `data_page_index` is that block, so "the footprint's pages" is a set of keyring leaves with no rounding.
* The FORMAT 25 precedent the brief cites is gone.
  A sketch page is now punctured whole with no successor (`erase_sketch_pages`, `db.allium` sketch section), and no successor in the code is read per page.
  This design is the first per-page successor reader.
* The trie metadata object is one record batch (`MetadataFile::write_to`): its pages are the schema, one batch holding every node and leaf statistics, and the footer, whose schema metadata carries the page directory (per-page digests) and the file's column sketches.
  "Patching the metadata pages a leaf's stats live on" therefore means re-encoding that one batch, so the metadata is patched as an object, through a successor on its batch page.
* The file's column sketches are HyperLogLog registers over every row of every page.
  A register cannot forget a value and rebuilding it needs every page, so a patched metadata object carries no column sketches; planning reads the file without them, as it reads a replacement today.
* `StoredOperation::Redacted` does not fit the slot.
  Its leg exists only in governed schemas (`operation_fields`), so a page of an ungoverned table has nowhere to put one without changing the file's schema page, and it requires the row's entity key and origin, which a governed table derives from the erased identity.
  The slot is instead the payload-free erase every schema carries, at the same iid and system time over all valid time: the shape a flush cut already writes for a version its ledgers hide (`LiveTable::masking_erased`).
  An erase hides only versions at or below its own system time, all of which the ledger erase hides already, so the slot changes no read at any cut.
* Every read already masks an erased version through its lineage's ledgers before any job runs, so the patch is about what bytes stay readable, never about what a read returns.

## Design

1. Footprint in, page patches out.
   The job's input per file is whatever pages the erase selected (ids, a predicate's resolution, a fork's own erase: w5-perase decides that), and its output is a `FilePatch`: the re-encoded data pages, the re-encoded metadata batch, and the keyring edits.
2. Each data page the footprint reaches is re-encoded by `redact_event_page`: each non-erase version the erase hides becomes an erase slot at its own row, so the page keeps its row count, its order and every address the trie metadata, the point directory and the run index hold into it.
3. The re-encoded page keeps its original's plaintext length exactly.
   Its IPC message is padded with zero bytes to the original block's metadata and body lengths, so the footer, the block offsets, the unit layout and every byte offset into the object stand, and only the page's digest changes.
   A slot drops buffers and never adds one (the erase leg is `Null`), so the re-encoding cannot outgrow its block; were it ever to, the pass refuses with an incident rather than puncture the page with no successor.
4. The patch is one sealed Arrow IPC file per file and pass, `patches/<issuer>/<position>-<id>`, holding the re-encoded data pages in page order, and one re-encoded metadata object beside it.
   Each erased data page `p` of object `O` gets `successor[(O, p)] = (patch, p', issuer, segment)`, and the metadata object's batch page gets one naming the re-encoded metadata.
5. The re-encoded metadata rebuilds each patched leaf's statistics from its re-encoded page alone, replaces each patched page's digest in the page directory, drops the column sketches, and carries every other leaf, node and digest byte for byte.
   No derived artefact is carried: a search run or other derived file of a patched file is dropped from the view and punctured where only the subtree reads it, as a replacement's are today.
6. Readers resolve successors per page.
   `Successors::follow` resolves, for each page of the data object and for the metadata batch page, the successor scoped to the nearest of the reader's lineage, transitively through the patch's own pages, and returns the file with a page overlay: each patched page read from the patch page that replaces it, and the metadata read from its replacement.
   Because the overlay keeps every byte offset, it is applied below the page reader, by the unit store reading a patched view of `O`, so the scan, point and projection paths read through it unchanged.
   The view's cache identity is the overlay, so two databases that read different overlays of one object never share a cached page.
7. The keyring swap punctures exactly the erased leaves: `Puncture::Pages` of `O` for the pages it patched, and `Puncture::Pages` of the metadata object for its batch page, each only where no root outside the issuer's subtree reaches the object.
   Every other page of `O` stays readable by everyone, under its original key.
8. A file never empties: a page all of whose versions are erased is a page of slots, so `follow` returns a file for every file, and `Patch::files: Vec<Option<_>>` and `Replacement::Emptied` go with the hard cutover.

### Composition across scopes

A successor names a page, never a descriptor, so a patch composes leaf by leaf.
Where a descendant `B` patched page `q` and its ancestor `A` later patches page `p` of the same object, `A` reads `(O, p)` through its own successor and `B` reads `(O, q)` through its own and `(O, p)` through `A`'s, since `B`'s lineage holds `A`.
Where both patched the same page, `A`'s pass reaches `B`'s view of it, the patch page `(P_B, q')`, and records its successor there, so `B` reads `O → P_B → P_BA` and `A` reads `O → P_A`.
The metadata batch page composes the same way, its successor chain following the reader's lineage.
The pass therefore dedups by the leaf a view reads, not by the file's data key: one original page read under two overlays is two leaves.

### Collection

The original stays reachable for its unpatched pages: the catalog keeps naming it, and its punctured leaves open for no one in the subtree.
A patch and the re-encoded metadata are reachable while the file whose leaves name them is, read fresh from the key home (`successor_objects`), as patches are today.
A crash after the patch is written and before the keyring swap leaves an upload tagged pending that no successor names: collection keeps it until the issuer's disposal, and the next pass writes a new patch and swaps, so the earlier one is an orphan that disposal sweeps.
A crash after the swap leaves the patch named and the pages punctured: the state the pass meant, which the audit then checks.
There is no state between: successors and punctures land in one compare-and-swap per keyring.

### Audit

The audit reads per page.
For each original only the subtree reads, every page its footprint reached must be punctured or hold no erased version, and its metadata batch page must be punctured; an unpatched page may still open.
For each file as a database reads it, through the overlay, every routed data page must hold no erased version, and its leaf statistics no erased value: the audit rebuilds the leaf from the page it read and compares.
`lost_pages` becomes per page: a page is lost where it is punctured and no successor sits on that page, since page 0's successor no longer stands for the file.

## The logkeeper-c7 rules

1. A bloom cannot remove an element, so a patched leaf's bloom is rebuilt from the surviving rows and never patched.
   `redact_event_page` returns the leaf rebuilt by `columns_for_event_page` over the re-encoded page; `a_patched_pages_bloom_and_bounds_are_rebuilt_from_the_surviving_rows` checks it equals the leaf of a page that never held the value.
2. Min/max, byte bounds and distinct counts are recomputed from the surviving rows.
   Leaf bounds and byte bounds come from the same rebuild; the file-level distinct count lives in the column sketches, which a patched metadata object drops, since recomputing them needs every page.
3. A slot carries no length, hash or type of the erased value, only that a row was here.
   The put leg loses the row, so no offset, validity bit or byte of the value survives, valid time widens to all time, and a governed row's entity key is emptied.
   Data files write no dictionaries (`ipc.rs`, "Dictionary ... columns, which XTDB never writes"), so no dictionary entry can keep one.
   `a_slot_carries_no_length_hash_or_type_of_the_erased_value` checks that two pages differing only in the erased value, of different lengths, encode byte-identically once redacted.

## Landing plan

Landed: `rtdb_format::page_patch::redact_event_page` and its tests.
Remaining, as one hard-cutover change with a FORMAT bump (the patch object, the successor's meaning and the punctured leaves are all stored shapes a previous build would misread):

* `ipc`: encode a record-batch message padded to a given block's metadata and body lengths.
* `storage`: `UnitKeyrings::lost_pages` per page; a patched-view read in `UnitStore`; `ObjectErasure` built with `Puncture::Pages`.
* `index`: `Successors::follow` returns a file (never `None`) carrying its page overlay; `TableTries::follow` drops nothing.
* `db` (erasure crate after wave 2): `erase` builds `FilePatch`es from the footprint's pages, `replaced_erasures` becomes per page, `LineageSuccessors` resolves per page, the audit and `successor_objects` read per page.
* `format_floor.rs`: the next FORMAT above main's, its cutover row, and the decode-refusal test.

Tests that land with it, unrun until the final pass:

* erasing one row of a large file patches only its page (and the metadata batch page);
* every other page of the data object is byte-identical and still opens, for the subtree and outside it;
* the erased value is absent from the data, the leaf statistics, the blooms and the bounds, as read through the overlay;
* reads at every cut, below and above `t_e`, see the row absent;
* a crash between the patch upload and the keyring swap leaves a pending upload collection keeps and a later pass supersedes;
* the audit passes after the pass and fails where a patched leaf's page still opens.
