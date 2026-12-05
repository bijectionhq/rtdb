# Per-page erase patching

Status: landed at FORMAT 80; the planned mark on derived files at FORMAT 88.
The specs state it (`rtdb-multi.allium` `EraseCoversTheIssuerAndItsDescendants`, `db.allium`, `gc.allium`, `trie-cat.allium`).

## What the erase job does

The job lives in `rust/crates/erasure/src/passes/erasure.rs`.
For each file a footprint reaches, as each member of the issuer's subtree reads it, it re-encodes the reached data pages into one page patch, rebuilds the file's metadata over them, and records the successors, scoped to the issuer, in one keyring swap with the punctures.
It punctures each patched data page, and the file's metadata and derived files whole, wherever no root outside the issuer's subtree reaches the object.
Every page the erase did not reach stays readable, by everyone, under its original key.

## Findings that refine the brief

* A data file's pages are its Arrow IPC blocks, and each block is exactly one unit page and one keyring leaf (`keys/src/unit.rs` `a_columnar_files_pages_are_its_units_pages_and_a_page_reads_alone`).
  A trie leaf's `data_page_index` is that block, so "the footprint's pages" is a set of keyring leaves with no rounding.
* The FORMAT 25 precedent the brief cites is gone.
  A sketch page is now punctured whole with no successor (`erase_sketch_pages`, `db.allium` sketch section), and no successor in the code is read per page.
  This design is the first per-page successor reader.
* The trie metadata object is one record batch (`MetadataFile::write_to`): its pages are the schema, one batch holding every node and leaf statistics, and the footer, whose schema metadata carries the page directory (per-page digests) and the file's column sketches.
  "Patching the metadata pages a leaf's stats live on" therefore means re-encoding that one batch, so the metadata is patched as an object, through a successor on its batch page.
* The file's column sketches are HyperLogLog registers over every row of every page.
  A register cannot forget a value and rebuilding it needs every page, so a patched metadata object carries no column sketches; planning reads the file without them.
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
4. A pass writes, per file view it patches, three objects under the issuer's publication keyring.
   The page patch, `data/<domain>/patches/<issuer>/<position>-<id>.pages`, is a sealed Arrow IPC unit holding the re-encoded blocks in page order (`write_prepared_file`), so each patch page has exactly its original page's plaintext length.
   The rebuilt metadata is published under a fresh `~objects/` name, tagged as an erase upload until the swap names it.
   The metadata patch, `…/<position>-<id>.meta`, is a CBOR record holding the descriptor body of a file that carries only the rebuilt metadata object and its run index, and that of a file that carries only the derived files of the view the patch was built over, which it drops.
   Each erased data page `p` of object `O` gets `successor[(O, p)] = (patch, p', issuer, segment)`, and page 0 of the metadata object the view reads gets one naming the metadata patch.
   A successor on page 0 rather than on the batch page keeps the lookup independent of the metadata's layout, and the whole metadata object is punctured anyway (point 7).
5. The re-encoded metadata rebuilds each patched leaf's statistics from its re-encoded page alone, replaces each patched page's digest in the page directory, drops the column sketches, and carries every other leaf, node and digest byte for byte.
   No derived file of the view is carried: each one the view shows is recorded in the metadata patch as dropped, and punctured where only the subtree reads it.
   The view is that of every database of the subtree reading the same data and metadata keys, so a derived file a fork child published on a file it inherited is dropped with the rest.
   A derived file published on the file after the patch, built over the patched view under a ledger mark the writer checks, is no derived file the patch saw, so `follow` keeps it and no artefact job rebuilds it for ever.
6. Readers resolve successors per page.
   `Successors::follow` resolves, for each page of the data object and for the metadata batch page, the successor scoped to the nearest of the reader's lineage, transitively through the patch's own pages, and returns the file with a page overlay: each patched page read from the patch page that replaces it, and the metadata read from its replacement.
   Because the overlay keeps every byte offset, it is applied below the page reader, by the unit store reading a patched view of `O`, so the scan, point and projection paths read through it unchanged.
   The followed descriptor carries the overlay as `SealedUnder.overlay` on its data object, and the catalog trie reads the data under the view key `<O>/~view/<overlay>` with no expected digest, since the view's bytes match no stored digest and each page authenticates under its own seal.
   A published descriptor never carries an overlay: `check_seal` refuses one, so only a reader's view has it.
   The view's cache identity is the overlay, so two databases that read different overlays of one object never share a cached page.
7. The keyring swap punctures `Puncture::Pages` of `O` for the pages it patched, and the metadata object and every derived file of the view `Puncture::Whole`, each only where no root outside the issuer's subtree reaches the object.
   The metadata's leaves and the derived files are built over the erased rows, and nothing in the subtree reads them past the successor, so puncturing them whole loses nothing and removes the column sketches with them.
   Every other page of `O` stays readable by everyone, under its original key.
8. A file never empties: a page all of whose versions are erased is a page of slots, so `follow` returns a file for every file.
9. A file the footprint reaches only through a search run, which holds an erased document, gets a metadata patch over no patched page: its derived files leave the view with it, and no data page is touched.
10. Each derived file records `planned`, the mark of the erase ledgers its build was planned under (`DerivedFile.planned`), which the writer stamps on every derived file a `Publish` adds as it appends it, and a log record or job reply carrying a derived file without one is refused.
    The writer's last ledger read before the append cannot fence an ancestor's erase, which lands in another log, so a derived file can be built before an erase and published after the erase's pass patched its file, over a view whose content reads clean.
    A derived file the footprint reaches whose mark predates the erase is therefore held, of any kind and whatever its file's content reads: the pass patches the file again, over no data page if none holds an erased version, drops it and punctures it.
    One planned at or after the erase was built masked by it and is left in the view.

### Composition across scopes

A successor names a page, never a descriptor, so a patch composes leaf by leaf.
Where a descendant `B` patched page `q` and its ancestor `A` later patches page `p` of the same object, `A` reads `(O, p)` through its own successor and `B` reads `(O, q)` through its own and `(O, p)` through `A`'s, since `B`'s lineage holds `A`.
Where both patched the same page, `A`'s pass reaches `B`'s view of it, the patch page `(P_B, q')`, and records its successor there, so `B` reads `O → P_B → P_BA` and `A` reads `O → P_A`.
The metadata batch page composes the same way, its successor chain following the reader's lineage.
The pass therefore dedups by the leaf a view reads, not by the file's data key: one original page read under two overlays is two leaves.

### Concurrent passes

Erase jobs are not serialised: each issuer's runs from its own Erasure timer on whichever pool node ranks first for its due prefix, and a writer reruns its chain's jobs inline after a root that dropped sketches, so an ancestor's and a descendant's passes, or two of one issuer's, can reach one leaf at once.
A patch is built from the leaf the reader's view ends at, so it is only right while that leaf has no successor the reader follows.
The job therefore reads its views and the leaves' successors from the key home past every lease, refuses a leaf that already holds a successor scoped to the reader's lineage, and records each successor with the set of successors the leaf held when it was read.
The keyring swap adds a successor only where the leaf still holds exactly that set besides the successor itself, and otherwise writes nothing to that keyring and refuses `rtdb.storage/successor-moved`.
The pass then rebuilds the erase over the leaves as they stand, up to three times, and past that fails, so its timer fires again.
A pass that fails so within `DEADLINE_MARGIN`, seven days, of the erase's `erase_by` raises `ErasureIncident::PassContended`, counted as `rtdb_erasure_pass_contended_total`, so an issuer that loses every pass to contention pages before its deadline rather than after.
Any other failure of a pass within the margin of an erase it still owes, a busy one included, raises `ErasureIncident::PassFailedNearDeadline`, counted as `rtdb_erasure_pass_failed_near_deadline_total`, unless the failure already carries an erasure incident; either way the pass fails with the same error.
The margin is judged on the upper bound of a fresh keeper witness, and a failure no witness can judge raises the incident too; clear of the margin the pass fails quietly and its timer's retry covers it.
A refused swap still names the pass's uploads, so collection takes the patches no successor names.

### Collection

The original stays reachable for its unpatched pages: the catalog keeps naming it, and its punctured leaves open for no one in the subtree.
A patch and the re-encoded metadata are reachable while the file whose leaves name them is, read fresh from the key home (`successor_objects`).
A crash after the patch is written and before the keyring swap leaves an upload tagged pending that no successor names: collection keeps it until the issuer's disposal, and the next pass writes a new patch and swaps, so the earlier one is an orphan that disposal sweeps.
A crash after the swap leaves the patch named and the pages punctured: the state the pass meant, which the audit then checks.
There is no state between: successors and punctures land in one compare-and-swap per keyring.

### Audit

The audit reads per page.
For each original only the subtree reads, every page holding an erased version must be punctured; an unpatched page may still open.
Where an erase of the issuer's named a successor on the first page of an original's metadata, or of a metadata a patch put in its place, that metadata and every derived file that patch recorded as dropped must no longer open.
The patch recorded them from the view it was built over, the one the reader followed, so the audit checks exactly what the patch punctured, and a derived file published since is read through the view like any other.
A derived file a database of the subtree still reads that the footprint reaches and whose planned mark predates the erase fails the audit whatever it holds, since no content read covers write histories and other non-search derived files.
For each file as a database reads it, through the overlay, every routed data page must hold no erased version: an erase slot is an erase, which the audit does not count.
`lost_pages` is per page: a page is lost where it is punctured and no successor sits on that page, and the job refuses a file only for a lost page it reached and does not read through an overlay.

## The logkeeper-c7 rules

1. A bloom cannot remove an element, so a patched leaf's bloom is rebuilt from the surviving rows and never patched.
   `redact_event_page` returns the leaf rebuilt by `columns_for_event_page` over the re-encoded page; `a_patched_pages_bloom_and_bounds_are_rebuilt_from_the_surviving_rows` checks it equals the leaf of a page that never held the value.
2. Min/max, byte bounds and distinct counts are recomputed from the surviving rows.
   Leaf bounds and byte bounds come from the same rebuild; the file-level distinct count lives in the column sketches, which a patched metadata object drops, since recomputing them needs every page.
3. A slot carries no length, hash or type of the erased value, only that a row was here.
   The put leg loses the row, so no offset, validity bit or byte of the value survives, valid time widens to all time, and a governed row's entity key is emptied.
   Data files write no dictionaries (`ipc.rs`, "Dictionary ... columns, which XTDB never writes"), so no dictionary entry can keep one.
   `a_slot_carries_no_length_hash_or_type_of_the_erased_value` checks that two pages differing only in the erased value, of different lengths, encode byte-identically once redacted.

## What the catalog record keeps

`follow` never rewrites a file's catalog `Summary`, and needs not: it holds no value over a user column.
Its `TrieMetadata` carries the row count, which a slot keeps, and temporal bounds whose valid-time edges are coarsened to the catalog's grain, which the audit checks (`value_bearing`), and whose system-time edges an erase slot keeps at its own system time.
Its iid prefixes bound iids a slot keeps, its positions are log positions, and its custody groups name groups, not rows.
`may_hold_erase` may go on saying a patched file holds none; no read or plan consults the file-level flag, and the leaf temporal statistics planning prunes by are rebuilt from the slotted page.
Every root `_iid` column gets a bloom whatever else does (`statistics::write_column`), and a leaf carries per-column presence counts, numeric bounds, byte bounds and blooms and no distinct count, all rebuilt from the slotted page; the file's distinct counts live in the column sketches, which a patched metadata drops.
The point directory holds page and row addresses and the page directory digests, of which the patched pages' are replaced.

## Landing

`rtdb-erasure`’s page codec (`redact_event_page`, `patch_block`, `patch_metadata`, `blooming_blocks`) and the padded IPC encoding landed first, then the page view in `UnitStore`, then the hard cutover at FORMAT 80: the overlay on `SealedUnder`, per-page successors and punctures, the per-page reader, collection and audit, with the whole-file successor job and its CBOR replacement patch deleted.


## Signed log frame evidence

A frame's random 32-byte salt lives with the plaintext in its payload under the erasable per-record key K_rec.
The position-bound commitment authenticates separate header and record leaves.
A reader verifies the commitment against the writer's signed batch before accepting decrypted content.
The writer seals the frame payload once on the write path.
`redact_event_page` and `patch_block` rewrite Arrow pages, which carry neither frame salts nor frame commitments.
The log side punctures per-record keys through `puncture_segment_records` for covered segments.
Puncturing K_rec makes the payload and salt unreadable under the punctured key view.
Logkeeper retains the original frame commitments until segment drop, and the ciphertext can persist under K_S until then.
An evidence pack retains the public header, opaque record leaf and batch position.
Recorded time can survive erasure as write metadata because the header carries no subject or user identifier and its salted digest is hiding.
