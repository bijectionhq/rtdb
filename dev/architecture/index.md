# Index subsystem

Spec: [index.allium](../../spec/index.allium) · Lean namespace: `RTDB.Index` · Crates: `rtdb-index`, `rtdb-typed-index`, `rtdb-storage-encoding` (`index_key`).

## Persisted signed keys

The rtdbix v5 section codec stores the common prefix length in the high seven bits of the sign byte, followed by a length-prefixed key suffix.
For example, adjacent keys `machine/20` and `machine/21` store the second key as nine shared bytes and the suffix `1`.
Each restart key starts from empty and the shared length stops at 80 bytes, below the fixed entry overhead.
The reader rejects impossible or nonmaximal prefixes and admits the omitted bytes before expanding the key.
A typed order ending in an Int64 discriminator and Timestamp retains up to six other Int64 or Float64 columns in name order as lossless residual fields.
The projection identity binds their names and backfills, so changing the selection requires matching coverage.
Existing coverage planning decides whether these fields can answer a projection or predicate.
A recorded read requiring base evidence still opens the row.

Payload blocks restart at each place and after 32 entries.
For example, the first temperature payload at a machine's place stores a literal.
If the next nine-byte temperature differs only at byte eight, its payload record stores a two-byte change mask and that byte after the mask-size tag.
The decoder copies unchanged bytes directly from the block literal, even for a reverse read whose lower bound excludes the literal.
A later slot may instead store its changed bytes against the preceding slot, when that is strictly shorter than the anchor delta.
For example, a temperature drifting by one low byte per sample stays a one-byte delta against its predecessor even after it has diverged from the literal in several bytes.
A width change, payload above 64 bytes or ineffective delta uses a literal.
Each sign still names its own version and cut.

Restarts make range decoding seekable.
The first entry and the first payload block boundary at least 32 entries after the previous restart store a complete key and a literal payload.
The section ends with a fixed-width directory of each restart's entry index and byte offset, then the restart count.
For example, 80 samples of one machine restart at entries 0, 32 and 64, so a window over entries 70 to 79 decodes from entry 64 and never frames entries 0 to 63.
A ranged decode binary-searches the restart keys in place, decodes forward and stops at the first key at or past the range end.
It checks directory order and bounds and every visited entry; the unit store's sealed object digest covers bytes it does not visit.
An unranged decode, used by fork clipping, merge, erasure audit and patch, validates every entry and the exact restart placement.

A read of key ranges in a run of more than 4 MiB fetches only the pages that hold them (`fold-persisted/src/persisted/section_read/paged.rs`).
A unit is sealed page by page and one name never holds two contents, so the read needs no digest of the whole run.
It first learns the outline of the run (`section::part::SectionOutline`): the size of the directory, the first key and the last key.
A range outside of them costs no fetch.
For any other range it reads the directory between the known restarts around the range, then the keys of three restarts for each loose end, side by side, until both ends are known to 128 KiB.
The outline stays in the decoded cache of the node, under its budget and until an erase of the unit, and each search adds the restart keys it met.
A damaged or missing part is answered as a damaged run: the entries are derived again.
The run is read whole if its ranges cover half of it, if there are more ranges than one for each MiB, or once the reads by pages took as many bytes as the run has and a quarter of the decoded cache has room for it.
Such a run is then held decoded, as a small run is.
Of a run that it reads whole the reader holds the whole object, so there a seek bounds the decode work alone.

A page in the order of an index does not open its whole ranges (`index/src/section/front.rs`, `typed/src/ordered_merge/steps.rs`).
It opens the front of each range: at first about as many row keys as it wants, and four times as many in each further step.
A front passes over an assertion whose retraction lies in the same file at or below the cut, and it keeps every other retraction.
Of a large run it reads pieces of 256 KiB to 1 MiB and releases each one before the next.
The page then answers up to the nearest key where a file stopped, and the next step starts there.
So a hundred thousand ended versions before the first standing row cost 20 to 30 MiB of reading, by the size of an entry, and no more memory than one piece.
Inherited runs apply fork clipping before range selection because clipping can change key order.
Flush, merge and erasure replacement each start an independent section.
The live head and repaired entries use complete keys.
Reset stores with earlier section encodings for this cut: there is no v4 decoder.

## Retained place occupancy

R77 uses an intrinsic section of every typed table to index retained occupancy.
The ordered place key groups postings for retained puts, with an original event identity, commit coordinate, valid-time start and opaque attachment digests per posting.
The v2 posting payload starts with the signed big-endian valid-time start in microseconds followed by the 32-byte unit digests.
A bitemporal fork excludes a put starting after its inclusive valid-time limit even before compaction rebuilds the section.
A put ending before the limit still contributes while retained.
A census requires v2 coverage on every participating file and rejects cursors and witnesses from earlier section identities.
The reader folds each place's eligible postings into its earliest and latest surviving commit at the cut.
The section carries no application cells and receives no live-row retractions.
`rtdb-embedded` (and `rtdb-engine-memory`'s `MemoryDatabase`) share the same transaction fold (`rtdb-fold-persisted`), adding the posting in each commit's section delta and reading the resulting retained section under the family erase mask.
Flush and replay use the ordinary signed-section path, while compaction rebuilds occupancy from its retained outputs and erasure masks exact versions and closed units.
An inherited section applies its fork cap, while a filtered fork materializes occupancy from its inherited rows during birth.
Old files enter coverage through index maintenance.
One section reader serves hot and cold runs (`spec/index.allium` S1-S6).
`index::section_files` enumerates a key's hot files and then the cold runs of every archive manifest that reaches the key's generation, each a `CatalogTrie` of its published descriptor read through the database's successors under its own cap (`persisted::cold_run_trie`), and `index::file_section` selects the sections of either.
Every section read (`repaired_sections_at`, `visit_occupancy_runs`, and the unit mask of `section_mask`) goes through it.
A manifest summary records the keys all its runs advertise or predate (`ColdManifestSummary::sections`), so `cold_unsectioned` and `cold_sectioned` count coverage from summaries alone, and a read loads only the manifests it opens.
A run offloaded before its table gained the index owes the key's section where it lies: `DomainJobs::section_requests` plans a `JobKind::ColdSections` for each such manifest (at most four per table and key per pass), and `build_cold_sections` derives the sections of its owing runs with the same `section_outcome` a hot backfill uses, stores the successor manifest, and publishes `Publication.cold_successor` with `ColdSuccession::Sections`.
The head replaces the predecessor's summary by the successor's; no run returns to the hot catalog, so an index over long offloaded history costs its sections, not the history's return to the checkpoint.
Until a manifest's successor lands, every section read of the key refuses `section-missing`.
A manifest whose erase settlement lags its table's latest erase plans no sections until `JobKind::ColdErasure` settles it (`spec/erasure.allium` `SettleColdErasure`).
Offload carries a run's sections on its descriptor, and keeps a run that still owes a maintained key's section hot until its backfill lands.
The serving read requires complete coverage and opens only index sections.

## Scope and invariants

`rtdb-index` owns the passive model for ordered, text, spatial and vector indexes (wave 46 I1 and round 27 converged 1, 3 and tie-break E1).
Typed tables supply declarations and rows through `rtdb-typed-index::index_projection` and SQL supplies them through `rtdb-fold-persisted::index::sql`.
`rtdb-index::lifecycle` owns the preparation deadline, the normalized coverage counts and the activation predicate shared by typed and SQL decisions.
The typed judge supplies a matching live stage for each new projection during evolution, and SQL supplies a matching live stage or a direct declaration.
The catalog supplies the observed counts at the decision basis.
Describe also receives any recorded stall information.
Fold-Persisted enumerates the same live-segment and overlay sources for coverage and read repair at a cut.
Its file-section selector binds the advertised run references to one projection and generation before handing them to coverage, reads, backfill or compaction.
Repair may reconstruct a missing section for its pinned read while the coverage observation still reports it as missing.
The typed write and replay adapter is `rtdb-tx::typed::derive`.
`rtdb-tx::index_derive` adapts SQL writes.
Each index is a place-partitioned derived ordered structure whose entries are a deterministic function of one row version.
The four kinds differ only in key, payload, group bound and residual check.
The index crate declares what a read token may carry: the purpose, the payload limit and the refusal of derived witnesses, recorded answers and section cursors.
`rtdb-read-token` binds the database, generation and purpose of each to a deterministic `rtdb-seal::Record`.
An outer locator carries the database, generation and purpose digest for validation before key acquisition.
Only the backends that seal or open tokens depend on `rtdb-read-token`, so the index contracts and the typed query model reach no cipher.
Hosted callers supply key material from storage key custody.
The embedded memory backend supplies its own key and uses the same authenticated envelope on native and WASI targets.

- A `Projection` carries an index's full identity: its `Kind` (columns and analyzer), its filter fields, its partition fields and its summed columns.
  `Projection::identity` digests it; a vector read's recall is a default outside the identity.
- `Projection::derive` maps one `RowImage` (place, id, `VersionId`, fields) to its entries.
  An entry's key is the ordered place, the partition values, the kind's key and the ordered id (`rtdb_storage_encoding::index_key`); its payload carries the filter fields' ordered values and the kind's residual input.
  - Ordered: the indexed values.
  - Text: one document entry carrying the token count, and one term entry per distinct token carrying its frequency.
  - Spatial: the leaf cell of the point, with the exact point as residual input.
  - Vector: the router generation and cell path (`VectorRouting`), with a data-independent one-bit code as payload; exact distances are re-scored from the row.
  A `VersionId` is the version's iid, system time and ordinal, so an erase names the entries it hides exactly as it names the rows.
- `Projection::delta` signs a commit's entries: it retracts the entries of the version a write supersedes or deletes and asserts those of the version it puts.
  Each `SignedEntry` names its version and the commit position that wrote it, so entries are version-exact at every retained cut.
- `Section` holds sorted signed entries: the head section the writer builds at apply, or one segment's section.
  `Section::encode` and `Section::decode` are the stored form of a segment's section; damaged bytes refuse `rtdb.index/corrupt-section`.
  `Section::merge` nets an assertion and its retraction only when both lie at or below the oldest readable cut.
- `IndexRead` reads every section at one cut under the `EraseMask`.
  `entries` seeks the range in every section and merges their unread heads in key order, forward or backward.
  It yields one assertion at a time after netting the signs for its key and version across the sections.
  `entries_bitemporal` also applies half-open valid-time and system-time windows.
  It nets each version at its first possible instant in the requested system window, since the visible valid-time coverage of that version only shrinks thereafter.
  `scan` collects the ascending stream for callers that need a materialized range.
  `summary` adds signed contributions, so row counts, integer sums, a text index's document count and total length, and a term's document frequency are exact additive summaries at any cut, with no correction at read time and no counter row.
  `rtdb-storage-encoding::exact_sum::coefficient` adds and negates four limbs for totals, text counts and contributor digests.
  Its `arrow` feature stores coefficients as Arrow decimal integers for the persisted fold.
  The default representation holds the same 32 little-endian bytes without Arrow.
- An index projection has no generation object of its own (round 27 E4, I5).
  Its stage lives on the committed definition, and `lifecycle::Preparation::allows_activation` admits the define that names it only when the stage matches and its coverage is complete at the decision cut, so a committed schema never names an uncovered index.
- `RouterGenerationId` binds a stage version to a `RouterScope`, the table incarnation, projection identity and logical place (round 27 E2, I3).
  The logical place uses the bytes in the derived key and keeps its identity across owner changes.
  `RouterGenerationState` has disjoint staged, active, tainted and retired phases.
  The place owner orders `RouterCommit` through the same transaction decision and replay path in `rtdb-tx`.
  Staging writes the lifecycle row and a separate model row with training-unit provenance in one transaction.
  Activation consumes coverage at the planned basis and checks that no training unit has been closed.
  A tainted router cannot activate, and retirement refuses while the learned model row is still admitted.
  The unsharded writer submits through `WriterHandle::commit_router` under the seat epoch and lineage erase-ledger fence.
  At N > 1 the shard that owns the place at the placement map orders the same request (`ShardWriter::commit_router`) under its own `(shard, epoch, home_epoch)` grant and the planned ledgers, and a stale owner, a fenced seat or a place it gave away is refused `SHARD_STALE`.
  A generation is the place's, not the shard's: its rows follow the place through a seat transfer.
  The shared database serving path routes each ranked place to `owner_at(place, cut)` and holds one `PinnedCut` over every owner through statistics, scoring and hydration (`ShardReads::ranked_cut`).
  Fuse repairs its second projection under the same pins as the first.
  The reader's current durable erase admission bounds the version set passed to the section views, including at a retained cut.
  Single-shard reads supply per-place views to the same typed statistics and scoring functions.
  `RouterTraining::fit` trains `RouterModel` on normalized vectors at one place and retains every sampled unit in the model's provenance.
  Learned binary splits use cosine pivots and grow in depth with the population.
  The split keeps ties together and leaves at least 64 samples in each child.
  The writer and replay validate the same model encoding, and the router rows stay outside the SQL relation catalog.
  The stage requires its pre-stage table rows to have flushed, so existing section maintenance can backfill them.
  `rtdb-tx::typed::derive` emits the staged model's signed entries for its place through the same apply and replay path as the flat entries.
  `RoutedDerivation` uses the committed model for section repair, retained-run backfill and pruning compaction.
  Activation checks for every live file's section in the held catalog as well as the owner's supplied coverage.
  The normal maintenance pass (`WriterHandle::router_pass`) goes in three stages. Each step plans at a fresh confirmed head and submits its change through the fenced router transaction.
  First it erases every model that must go, up to 32 in a record, until none is left. `outlived_models` finds them from the lifecycle rows: those of a changed table that the history floor has passed. It loads no other model and no training comes before it. A record that fails is tried again with one model each. `models_under` finds those of a fork that missed an erase in an ancestor, and the fork erases them before it records its mask ([erasure](erasure.md)).
  Then `generation_step` activates and calibrates the generations that are not finished. It loads the model of one generation. What a pass read of an active generation is kept in memory (`RouterProgress`), so each model is read once after a writer opens and again after a restore. This stage gets half of the time of a pass.
  Last, `untrained_places` counts the vectors of each place from the flat sections, one file at a time, and `training_step` trains the places with more than 256 that have no model.
  A training samples up to 4,096 admitted version identities by deterministic hash priority from the signed flat section, reads those versions, and records their training-unit digests.
  A model whose training data was erased no longer occupies the place's maintenance slot.
  The place is trained again after `RETRAIN_PAUSE_MICROS`.
  A pass trains at most 64 places and starts none after 60 seconds. It begins at another place each time. A place that fails is logged and holds up no other one.
  Nothing counts the deletes of a place, so in a table that is always written each place with a model is trained again once per history window, 7 days by default.
  One round of one place takes a share of an erase, the retirement, a stage, an activation and a calibration, and reads up to 4,096 rows for the training and up to 1,024 for the calibration.
  For 10,000 places a round takes 313 erase records in one pass. A record reads its 32 models, 1.4 MB at 1,536 dimensions and at most 5.6 MB with a unit on every sampled row, and the lifecycle rows, about 4 MB.
  The trainings take at least 157 passes. A pass runs at most every 30 seconds (`AgentOptions::job_every`) while the table is written, so with passes of up to 60 seconds that is about 80 minutes to 4 hours, and up to 51 million row reads. These figures are computed from the constants and not measured.
  Two things can make it longer. A stage needs a head at which files hold every row of the table, and no commit of the database between that head and the stage. The pass flushes up to four times for it. A database that is written more often than a training takes gets few models or none, and its searches read the flat sections.
  Maintenance is not the only reader of the models. Each vector search and each typed write reads the models of all places (`committed_vector_routers`, `router_reads`), and the upkeep of the sections refuses more than 64 MB of them together with the registry (`REGISTRY_READ_BYTES`), which is about 1,500 models of 1,536 dimensions.
  So still plan for some hundreds of places with more than 256 vectors in one database, not for thousands.
  `committed_routers` also masks any router whose `training_units` contains a unit closed in `LineageErasures`, closing cross-fork and post-restore leaks before a descendant records its own model-row erase mark.
  Exact vector reads (`Nearness::Exact`, `recall == 1.0`, or label-scoped vector reads) seal `Sections::ExactVector`, keeping them quiet on router lifecycle transitions and calibrations while approximate reads and `NoActiveRouter` fallbacks continue watching routers.
  When coverage depends on a pending flush, the pass requests the existing flush policy and the paced backstop retries.
- `IndexSurface` names the purge surfaces of an index (I8): segment sections, head sections, and for vectors the router generations.

Derived entries are never logged.
The writer derives them at apply from the row it writes and the before-image it already holds; followers, recovery and shard moves re-derive the head section from the log tail, so they stay a pure function of logged state.

## What says that a row is found

An index that lacks a row's entry hides the row from an answer without an error.
Every kind needs the same four facts: the write posts the entry, each run carries its section or the read refuses, the entry's key and the seek's key come from one function, and the seek reads every key that the filter can select.
The first two are common to all kinds.
`typed/derive.rs` and `index_derive.rs` `derive_write` derive a write's entries, and `SectionDerivation::derive` a backfill's and a repair's; both use `Projection::derive`.
`RTDB.Read.PairedEntries.every_write_keeps_the_pair` says that each version is asserted once and retracted where it ends, and `RTDB.Read.SectionStatus` that a run without the section refuses unless it predates the table.
`RTDB.Read.RunDerivation.a_table_of_replayed_runs` says that a write and a replay of the retained history give a run the same entries.
`RTDB.Read.SectionHistory.a_served_section_holds_each_row_of_its_cut` joins them over the life of an index: whatever flushes, backfills, retirements and merges made the runs, a run that says that it has the section has every entry of its events.
`RTDB.System.CommittedPostings.a_seek_finds_each_committed_row` joins them with the committed history: a served seek finds each row that a read at its cut shows, and a posting that stands and that no erase hides is such a row.
So an index can be built, dropped and defined again while the table is written.
A read may use an index from the commit that puts it in the definition, and never uses a stage.
The activation needs every section at its basis, and each read tests every run again, so a wrong coverage costs a repair and never a row.
The row test compares two values as their keys sort (Verus READ-KEY-7, link `lex_order`).

| Kind | Posts | Seeks | Both must agree on | Law that exists |
| --- | --- | --- | --- | --- |
| Ordered, typed | `Projection::derive` | `typed/src/seek.rs` `read_seeks`, `ordered_page`, `aggregate_index` | The order of the key tags and of `Value`, one float order, null as its own key | `RTDB.Read.OrderedPostings.a_seek_loses_no_row` (link `ordered_postings`), `RTDB.Query.IndexBounds.window_exact`, `RTDB.Recovery.OrderedIndex.serve_exact`, Verus `seek_window` |
| Ordered, SQL | `SqlImage::append_ordered_field` | `sql-indexes/src/ordered.rs` `section_range` | The family of the column and of the bound; a bound of another family, a zero and a NaN bound no range | `RTDB.Query.IndexBounds.range_exact`, Verus and link `ordered_selection` |
| Unique | The entries of the ordered index | `CountRange::OrderedPrefix` in `judge.rs` | The whole tuple, with a null compared as a value | The ordered posting laws, `RTDB.Read.SignedCount`, Verus `adapter_submit_judge` for the rule of the count, and Verus READ-KEY-1 and READ-KEY-7: two tuples have one prefix exactly where their values tie |
| Counts | The signs of any section, and the family keys of a total | `IndexRead::count`, `total_group_range` | One position for each sign, `retained_field` for the key of a group | `RTDB.Read.SignedCount.a_count_is_the_number_of_standing_versions`, link `section_blocks`; Verus `float_bits::retained_words` for the word of a float in the key of a group |
| Covering | `Projection::filter_payload`, by `retained_field` | `CoveredFilter`, by its inverse `split_retained_field` | The names and backfills in the projection's identity | Verus `float_bits::retained_words`: a float is read back bit for bit. The other types have the ordered form |
| Text | `analyze_document` over the declared columns | `TextRead`, by `TEXT_DOCUMENT` and `TEXT_TERM` | One analyzer and stop-word policy, and one split of long tokens | None for the seek |
| Vector, flat | One entry for each vector that has a cosine distance | `vector_flat_range`, the whole place | No row under the index has a vector without a distance: writes refuse one, the build stops at one, and a search that meets one refuses | None for the seek |
| Vector, learned | The cell path of the committed model | The cells that the ranker opens | One model version for both; an answer that cannot be certified refuses | None for the seek |
| Spatial, points | The leaf cell of the point | The leaf ranges of the area's cover | Every point of the area lies in a sought leaf | Verus `spatial_candidates`: its key is sought. That a cell which is told to miss holds nothing of the area is a premise |
| Spatial, areas | The cover of the stored shape | The same, and the cells above each leaf | Both covers hold every leaf that the shapes meet | Verus `spatial_candidates`: one of its cells is sought, under the same premise |
| `_units`, `expires`, places | `seek/row_postings.rs` | `seek/reach.rs` | The digest of the unit, or the instant, then the row's storage key | `RTDB.Read.IndexPostings.selected_version_is_found`, Verus `change_reach` |

Under cell recipe v2 a stored area could lack a cell that it meets ([history](spatial-recipe-proposal.md)). Recipe v3 covers stored shapes and queries by one rule.
SQL statements that write or assert, and reads inside a read-write transaction, therefore do not read a spatial index.

The ordered law is the pattern for the other kinds: keep its facts about writes and runs, and replace `window` by the keys that the kind seeks.

### What a text or vector read may leave out

A read may leave out a row only where this table says so, and an answer that is not the exact one says so itself.
Any other lost row is a defect.

| Read | It may leave out, by intent | It never leaves out | Where the answer tells |
| --- | --- | --- | --- |
| Typed text | A row that the query does not match under the index's analyzer: a stop word is no term, a wildcard is tested against stems, and `simple` keeps composed and decomposed characters apart | A row that `matches_row` selects. A pattern that needs more memory than the budget refuses and drops no term | The page's cursor. `text_served.mode` names the statistics that gave the scores |
| Typed text, by published statistics | Nothing. Scores use a sample in which each count is within 1/64 of the corpus, or within one, so a row can stand on a later page than exact statistics would give it | A row over all the pages, which share one cut and one sample | `footprint.text_scores_may_be_sampled`, which the definition, the reader's scope and the request decide. `text_served.mode` tells whether a sample was used, except where the table has scope labels or expiry, or the read has a pattern or an indexed place set |
| SQL `MATCH` and `SEARCH_SCORE` | As typed text | A row that the scalar selects: the postings only nominate, and a grammar that they cannot answer reads every document | `text_statistics_footprint` of the cursor says whether the scores used exact statistics; no server protocol carries it |
| Typed vector, exact or recall one | A row whose vector is null | Any other row. A zero vector refuses with `rtdb.vector/zero-norm` and one that is not finite with `rtdb.vector/component`. More than 65,536 candidates refuse with `VectorWork` | `exact` is true |
| Typed vector, approximate (the default, 0.95 without a declared recall) | Up to the part of a page that the recall target leaves open, among rows at or beyond `bound`. A later page does not bring back a row that sorts before its cursor | A row nearer than `bound`. A page that cannot be certified refuses with `VectorWork`, and a router without its calibration with `VectorUncalibrated` | `exact` is false, with `mode`, `recall_target` and `bound`. `exact` is true where every cell was opened, or where the distance ceiling excludes the rest |
| SQL order by cosine distance | Nothing. The declared recall sets only how many cells it opens first | A row among the first offset plus fetch, at most 128. It stops where that many live rows are strictly nearer than each unopened cell, and any other statement reads the whole section | Not needed |
| Fused | A row outside the best 128 of every component, and what an approximate component leaves out | A row within the best 128 of a component | `truncated` and the vector report of each component |

`exact` speaks of its page alone: a page after an approximate one can be exact and still follow a page that left a row out.
The cursor carries that fact, and such a page sets `after_approximate`.
All pages together are exact only when each is `exact` and none sets `after_approximate`.
The router's bound for a cell is lowered by a slack above the rounding of the projections at 4,096 dimensions (`split_distance`), and SQL lowers it again for the rounding to float32 (`sql_lower_bound`).
Both hold by an argument on paper, which no proof checks:

- The nearest point beyond a split has the similarity `q·e + √((1 − q²)(1 − e²))` for the projections `q` and `e` of the probe and the edge on the unit direction.
  Rounding moves a projection by less than 1e-12 at 4,096 dimensions, also over a very short direction, because the error of a product sum scales with the length of the direction.
  `split_distance` adds 1e-8 to each factor under the root and takes 1e-8 from the bound, so the bound stays below the distance of every row beyond the split.
- The narrowing to float32 turns each of the two vectors by at most 6e-8, so it moves a cosine distance by at most 1.2e-7, and `sql_lower_bound` takes 1e-6.
- A row without a cosine distance in SQL stands in the exceptions, and one visible exception sends its place to the whole section.
- A condition, an expiry, a point restriction or a write of the transaction does the same, because a row that they discard would count as a witness.

The spatial defect therefore has no counterpart here, and SQL statements that write or assert keep the vector index.

## Physical maintenance (`rtdb-fold-persisted::index`)

For a history-preserving merge, `SegmentCompactor::write_indexed_pages` derives maintained projections from the output page events.
`output_section_rows` reads their complete IID histories at the captured input root once per task and recency output, shared by all projections.
A predecessor can lie outside the merge, so replay advances across every event and emits only for the output's own matched pieces.
A failed read or piece mismatch stops the merge before publication.
`derive::replay_events` groups equal replay precedence and valid start after sorting for both signed derivation and `sql::current_text_entries`.
The latter feeds `rtdb-tx::index_derive::rebuild_partitions` and refuses multiple IIDs because its coverage belongs to a single row.
At one instant, unpositioned commit 4294967295 precedes even the minimum signed transaction, and transaction 1 at ordinal 18446744073709551615 precedes transaction 2 at ordinal zero.
The section stamp projects a version only after ordering.
A stamp alone cannot distinguish absent and zero transaction IDs.
`RTDB.Core.Temporal.replay_piece_iff` characterizes a tie including IID and valid start.
The logical basis fold has no physical piece discriminator and rejects a repeated event even with a substituted operation (`native_retry_refused`).
Neither test detects omitted history or supplies the captured version, seen erase frontier or final authorization.
A second occurrence of the same IID in a group refuses derivation, even for an unowned before-image.
For N events and a widest tie of T, this costs O(N log(T + 1)) comparisons and O(T) transient identities beyond the replay sort.
A disjoint surviving piece at another valid start remains distinct.
Output reconstruction costs a history seek per nonempty output bucket and can revisit an entire timeline across buckets.
Occupancy alone needs only the output puts.
Only keys lacking a maintained derivation still use the input section carrier.
A catalog digest binds bytes to the declared run, while completeness of the root, original histories and initial flush remains a producer obligation.
When a complete-table merge prunes history, it derives output sections from the events actually retained by the merge.
Each merge task has a disjoint IID range and derives a row's changes against that row's retained history across recency outputs.
A signed change from a pruned intermediate event cannot survive as a dependency in an output.
A subsequent file repair uses the same retained history and derives the same contributions at readable cuts.
A read of an incomplete live segment reconstructs its section from retained row history and replaces the segment's partial section for that read.
A captured SQL section validates its active declaration and table incarnation against the admitted partition.
Ordered, search, spatial and vector claims restrict their signed ranges to the canonical places its share serves.
The reader checks the owner pin again after section repair.
It nets that read's transaction-local events with the retained sections and applies the same version erasure mask.

The shared point law in `RTDB.Read.Sections.Posting.native_residual` preserves the resolved sequence under a conservative posting predicate.
For SQL flat cosine, numeric, null and residual ranges together exhaust the projection.
The calibration alone certifies nothing outside the opened cells, so a SQL read stops early only at the strict distance certificate of `FirstPageRecall`.
For SQL spatial search, residual keys survive even an empty cover and an unavailable cover scans the whole place.
With a usable cover, geometric containment of exact matches remains a kernel premise.
Bounds must preserve equal-score contenders until the complete tie key decides them.

- `SectionKey { table, identity, generation }` names one index's sections: the table, the projection identity and the table generation the entries were derived under, so a table dropped and defined anew starts with no entry.
- A staged write carries the signed entries it derives (`StagedWrite::with_index`), a key for every index of every typed table it writes.
  The typed store derives them in `rtdb-tx::typed::derive` from the versions the write starts from, read from each written row's history at the write's basis (`RowHistories`): the leader reads them in its decision's read set (a history it did not read is a miss, prefetched before it decides again), and a follower or replay prefetches them at its head before the synchronous apply (`TransactState::index_reads`, `Committed::make_resident`).
- A SQL table's ordered declaration derives signed, bitemporal entries, using the SQL scalar key codec and the version's IID.
  SQL apply, replay, repair and backfill take the signed prefix from the same locality value used to key that row's IID.
  The logical prefix is the typed handle of that value for a table declared with a logical place and the empty byte string at Home.
  Each path uses the table generation in force at its cut.
- A SQL search declaration maintains one text projection per indexed column under its analyzer.
  The section identity binds the SQL row IID encoding, so a typed declaration with the same analyzer and column cannot claim that section.
  Its retained term and document sections use the shared analyzer and carry the same valid-slice and erasure evidence as typed text sections.
- A SQL vector declaration maintains flat signed sections and a signed section for each matching staged or active committed router.
  The flat identity binds the SQL IID encoding and the vector dimensions, with recall held as a read option.
  Routing scales finite SQL cosine operands before narrowing to the shared router's float32 domain.
  Apply and file repair use the same event fold and the same model for a routed section.
  The owner selects training and calibration samples from the flat signed projection and resolves their exact row versions.
  SQL training groups the numeric cohort by the canonical signed place prefix and excludes the null and residual ranges.
  A committed SQL model and its activation-cut calibration cover the same canonical place under that table incarnation.
  SQL samples use the same router components as the section and carry their erasure units into the model rows.
  Calibration runs through the shared activation-cut kernel.
- A SQL spatial declaration maintains signed cover keys for tagged WKB geometries and observed positions, including their declared partition values.
  The section identity binds the SQL row IID encoding, the geometry encoding and the cover recipe.
  A non-null value for which the cover cannot be derived contributes a candidate for exact residual evaluation under the same validity and erasure rules.
- The pinned SQL catalog keeps staged declarations alongside active declarations.
  Apply and backfill maintain both sets under the table incarnation at their cut.
  SQL binding and `xt.indexes` resolve active declarations from that cut.
  A SQL release that adds a projection checks a signed-section coverage read at its decision basis.
  When backfill is needed, the first attempt commits only hidden stages and reports `rtdb.sql/index-building`.
  The stage receipt has a separate namespace, so the same retry key can activate the index and commit the rest of the selected branch after coverage completes.
  Lowering the SQL system-time cap retains those owner pins.
  Each owner contributes only the places it held at the cut, and ordered SQL scans merge the owners' heads in index order.
  The scorer admits published epochs across the selected places under one `PartitionBudget`.
  Historical windows, inspected reads, overlays, missing checkpoints and an exhausted epoch budget use exact corpus statistics from the captured signed sections.
- Applying a write adds its entries to the active live segment's `HeadSection`; freezing a segment freezes its head sections with its rows, and erase masking applies to both.
- A declared total (wave 46 I6, round-27 E7) is an ordered projection keyed by place and group values, with one count and the declared Int64 or Decimal sums.
  No definition declares the group clearance projection, whose identity tag 11 stays reserved.
  A Decimal input has precision from 1 to 38 digits and scale from zero through precision.
  A non-null value contributes its signed coefficient at the declared scale, and null contributes zero.
  Definition admission refuses unsupported measure types, including Float64.
  Its entries name exact valid slices.
  An overwrite retracts the previous slices it touches and asserts their surviving fragments, so a valid window counts only the live slices that intersect it.
  An expiry excludes both signs at the expiry time and an erase masks both signs by version.
  An ordered row projection on a temporal or expiring table uses the same signed slice representation, with a distinct identity.
  The section reader excludes keys without eligible slices before the read resolves the row points.
  The committed-write witness projection uses the same sliced admission before it passes either sign to the shared matcher.
  The read adds these signed section contributions at the selected cut.
  It keeps cached prefixes and merged place totals exact even when intermediate coefficients exceed 128 bits.
  `IndexDef.Total.overflow` applies once to each final coefficient, over the signed 128-bit range.
  Refuse returns `NumericValueOutOfRange`, and Clamp returns the nearest endpoint.
  The existing 16-byte, big-endian `Answer.Total.sums` carries the coefficient, including for clamped sums.
  Each sum takes its scale from the column that `IndexDef.Total.sums` names in the definition at the selected cut.
  Complete key blocks use signed commit prefixes grouped by exact valid slice and expiry.
  The section derives each block summary from its entries on first use.
  For a restricted read, Section::summarize checks only versions selected at this cut, slice and clock against the current erase mask and admission.
  A partial block or any selected exclusion uses the direct signed fold for both values and contributor evidence.
  This costs at most 128 occurrence checks per full block before fallback and retains no second version set.
  Equal totals can hide a replacement, so a new reader repeats admission even on a warm block.
  A prefix belongs to one immutable section and supplies no evidence of catalog continuity or definition identity.
  Covered typed aggregates use the same block summaries over ranges and prefixes of ordered row projections.
  A scoped aggregate intersects the query's prefixes with the admitted stored labels before any signed entries or summaries contribute.
  A scoped named total applies the same admission directly when its group tuple includes the stored label.
  Floating groups and extrema can use covered prefixes, with floating comparison predicates evaluated on the decoded values in typed order.
  Their bounded section pages continue at an authenticated prefix position under the same retained cut.
  At ordering, an indexed place-set observation replays the signed aggregate or ranked page over the resolved membership at the predecessor.
  Signed text, vector and fused replay hydrate the visible predecessor slices admitted by the recorded valid selector before comparing the logical page.
  Text score and vector work are counted per effective slice, including when a later row version divides an earlier version into two surviving slices.
  Multi-slice ranked continuations break tied rows by valid start before physical origin and resume after the logical slice.
  A flagged replay over an unindexed family enumerates the current member places from the predecessor's place index.
  The embedded predecessor uses the same signed page evaluation as its serving source for text, flat-vector and fused guards.
  An admitted staged text document's expiry rechecks its corpus even if the residual filter omitted that document from the result.
  `IndexDef.Total.keeps_erased` selects a distinct total projection identity.
  An expiry-folded count combines carries strictly below the surviving history floor within their projection and place.
  It keeps the individual entries at and above the floor for retained reads and signed witness matching.
  The folded head also has a grouped carry register keyed by projection section, ordered place and group, and settlement time.
  It checkpoints counts and signed 256-bit measure coefficients in `rtdb.fold.GroupedExpiryCarries` so combining owner partials can apply the overflow policy after all contributions.
  Each admission records its settlement time and version, and exact reads and forks admit only coordinates through their captured cut.
  Signed assertions and retractions identify their source by IID, system time, transaction version and within-commit ordinal.
  It combines only expiry admissions of the same ordered group below the retained history floor.
  Live erase admissions retain their valid-time boundaries through compaction.
  A fork caps the inherited register at the selected parent cut.
  A carry subject to a valid-time selector keeps its admission time.
  The ordered definition judge admits it only when its group, partition, filter and measure fields lie outside erasable unit coverage.
  It refuses covered fields, including Decimal measures, as `ErasedAggregateField` before staging or declaring the projection.
  Whole-row unit coverage permits an ungrouped count per logical place.
  A fresh typed definition can declare which application fields are outside unit coverage for grouped carries via `TableDef.uncovered_fields`.
  The ordered judge fixes that set for the table generation and preserves it across stages and evolving definitions.
  Expiry folding and live `keeps_erased` can group and sum these fields without an escrowed bound.
  The writer authenticates the exact ended row version, elapsed deadline and admitted group transfer before sealing its effect.
  The reader combines the retained prefix and signed row partials at the captured cut before applying overflow.
  The live matcher nets a grouped transfer only with the retraction of its settled source at that same cut.
  A carry contains its admitted group key and additive summary, with no row id or payload.
  An exact typed erase that removes a current, unexpired contribution carries the admitted projection identities and any grouped contribution in its signed record.
  Apply authenticates the event and settles one contribution per admitted projection at the same cut as the erase.
  The erased version and its payload are masked and purged as usual.
  The signed head's erasure section checkpoints the residue independently of row and index files, so file repair cannot reintroduce a source value or remove the count.
  A named total includes the payload-free counts whose place and carry interval it selects.
  A governed table admits a residue to label-scoped readers only when the label is the structural place.
  The purge receipt includes the owning database's projection identities from its sealed erase record and collects each settled owner's confirmations.
  A partial stays with its owner through a split and moves only with its owner's last cell of the place, absorbed under (giver shard, `Place` version).
  The purge receipt lists every shard's totals and settles only once every shard database confirmed each total the erase kept (SHARD-v2 ix-guard, R28).
- A flush writes each frozen head section beside the file it publishes for the table (`publication.File.sections`, `PAGE_FORMAT` 26), sealed, referenced and retired with the file.
  A filtered fork's birth file carries the sections derived from its rows alone (`derive_rows`).
  A merge carries its inputs' sections into its outputs, merged with `Section::merge` without netting any pair, and splits them by output.
  An original assertion follows its version.
  A retraction or an assertion of a surviving slice in a later commit follows its row's first event at that commit's system time.
  An entry whose writing event the merge dropped (a version an erase in its row hid, which every read masks) goes with its row's newest kept event, or with the current output where the merge kept none of the row.
  A section of a projection that nobody maintains is carried without the entries of the versions that the merge's mask erases.
  Under a mask that closes a unit only the occupancy section is carried, without that unit's postings, because no other entry names the units of its row.
  For a maintained projection whose input section is missing or damaged, a retaining merge derives that input's contributions from retained history and assigns them to its outputs.
  Maintenance plans missing sections from the root published after compaction.
- A file's section is a pure function of the file's rows and their rows' retained history (`SectionDerivation`, implemented by the typed store as `TypedDerivation` over `derive_file`): each event applies in commit order over the versions before it, and only the file's own events emit, at their own position and system time.
  In `derive_event`, ordered disjoint assertions ending after the replacement starts and starting before it ends form one run.
  Two partition points locate it even when the replacement crosses holes.
  Text, vector and spatial postings use the same zero to two surviving edges spliced into the next before-image.
  The original version owns both signs, so expiry, erasure or label exclusion of the new put cannot revive the superseded source.
  Locating a run takes logarithmic comparisons per version, while moving the suffix and posting all affected keys can still take linear work in slices and emitted entries.
  Projections that store the row's valid slices retract the original exact assertion keys and reassert the fragments under that source version at the replacing event's position.
  `persisted::file_row_groups` reads bounded groups of rows under the file's fork cap and the lineage erase masks, with every retained event of each selected row.
  Each file piece consumes one matching history occurrence by row version and valid start in `derive_file`.
  Equal versions at different valid starts must not cause sibling pieces to emit twice across two repairs.
  The common `replay_order` breaks precedence ties by valid start so both repairs agree on which event retracts an older unsplit key.
  The retained fact fingerprint binds the slice end, operation and image independently of recency and physical field order.
  A duplicate, mismatch or outstanding piece refuses the whole derivation with `CORRUPT_PAGE`.
  This checks the selected file against the history read and still relies on the snapshot enumerating other files that supply before-images.
  Backfill publishes the signed runs of one file and projection together on the file's descriptor.
  A build failure can leave a coded diagnostic on that file's descriptor, where persisted coverage reports it as a missing section with a stalled build.
  `Read::Describe` includes one recorded stall code per live stage with a failed missing section at its pinned cut.
- Staged generations (round-27 E4, wave 46 I5): an explicit `Stage` records a target projection with an owner and an expiry.
  The transaction records an applied stage as ordinary `rtdb.tx.SubmitFrame.Writes`, with projected columns on `rtdb.tx.Lineage.Evolves.StagedIndex.added_columns`.
  The former implicit stage outcome and the old index-level staged columns field are retired from the internal transaction protobuf.
  A `Define` adding or changing a projection requires a live stage and coverage at its decision cut, or it answers `IndexBuilding`.
  `maintained_keys` names declared indexes and live stages, so the writer derives their sections as writes apply and maintenance backfills earlier files while a stage is live.
  A live segment can publish a section only if it derived that index for every write of the table's generation in the segment.
  An incomplete live segment counts as missing until a writer flushes its rows and backfill attaches their sidecar.
  A fork inherits its source's flushed descriptors by reference, including their sidecars.
  Prefetch makes the table's catalog resident at that basis and checks its retained files, durable live segments and speculative writes as one observation.
  Missing coverage returns an unrecorded, retryable `IndexBuilding` refusal.
  The writer reads coverage from the same admitted predecessor as the sections.
  Once every segment is covered, the define commits with its batch and clears the index from the staged set.
  The interim `IncompatibleDefinition` refusal of an added or changed index is gone.
- Maintenance materializes missing sections (`JobKind::Sections`): the domain asks the owner of the projections (`Projections`, carried by `DerivedKinds::sections`; the typed store's `TypedProjections` reads the definition registry at the job's root) which index keys the database maintains, offers one job per table a live file of which lacks one (`unsectioned`), and the job derives each section (`derive_section`) and replaces the file with a copy carrying it (`rewrite`, same trie and lifetime).
  This is a staged generation's backfill, and the persistent repair of a section a merge could not carry; a domain whose databases declare no index runs `NoIndexes`.
- `repaired_sections_at(snapshot, storage, key, range, cut, repair)` is the one read path: every live segment's head section and the section beside every live file of the table, under the lineage's erase ledgers.
  Repair handles a missing section descriptor, a lost object and damaged stored bytes through the captured read view.
  Lease, custody and other storage refusals propagate through that view.
  A file whose rows all predate the key's generation holds none of its entries and is passed over; a file whose section is missing, does not match its digest or does not decode has it derived again through the `Repair` it is given, so the answer is the same and there is no decline.
  The typed adapter read (`OrderedRanges::index_entries`) reads ordered-index entries through `repaired_sections_at`; a pinned shard cut's `SectionSource` reads through it too, handing it the memory it is charged to and the typed store's derivation from the definitions at the pinned cut (never the head's), so a missing or damaged section of a shard's file is derived again in memory (nothing is enqueued; each shard's own maintenance writes it back); an index no definition maintains refuses `rtdb.index/section-missing`.

## Status

The model and the typed store's ordered indexes are cut over: the logged `table$ix$name` tables, `IndexWrite`, and the `SEEKABLE` marker are gone, and an evolving definition that adds or changes an ordered index is refused until a staged generation backfills it.
- Erasure (stage 7): `Patcher::patch_file` rewrites every section beside the file it patches without the entries and retractions naming an erased version, in the same patch; the metadata patch's replacement carries the file's whole section set (`LineageSuccessors::follow` takes it), and the replaced section objects are punctured with the file's derived objects.
  The erase audit counts any section a database still reads that names an erased version (`EraseAudit::index_sections`), and `EraseProgress::Swept.index_sections` sums the rewrites into the purge receipt's `PURGE_SURFACE_INDEX_SECTIONS` line; `PURGE_SURFACE_INDEX_HEAD` dates the head's masking at the erase cut; `PURGE_SURFACE_INDEX_ROUTERS` accounts for retired learned router state.
  An erase by unit taints each affected router and adds its model version to the ordinary erase ledger in the same transaction.
  The page patch and log punctures apply to that model row as to every erased version.
  The model's storage iid determines its learned section identity, so the existing erase ledger names every section routed by it.
  The page patch drops those section descriptors and punctures their superseded units even where the file holds only surviving data rows.
  Reads, flush and compaction exclude those sections under the same ledger.
  Once the erase audit and regional punctures settle, the unsharded place owner commits retirement and the erase job records `RouterRetirement` evidence.
  Every model named by the erase must have evidence after the erase cut from every database the erase reached, the issuer and each shard database its ledger entry names, before the receipt settles: a shard that ever held a place keeps the copy it held, and retires it in its own stream (`ShardWriter::retire_routers`), or reports a version above the erase where it holds none.
  The router surface binds the model storage ids, owner databases and retirement cuts into its digest.

Typed text declarations carry a named `rtdb-text` analyzer and stop-word policy (`IndexDef.text_analyzer`, default `simple`).
They can declare ordered scalar filter fields (`IndexDef.text_filter_fields`), which enter the projection identity and the posting payload.
The scorer tests covered predicate terms from those fields after computing corpus statistics.
The text epoch replay checkpoint retains the live counters beside the immutable published counters.
Resuming a checkpoint validates the commit order and the full published drift box, including terms that disappeared from the live corpus.
The per-place delta decoder nets both signs of a complete admitted commit before the publisher evaluates drift.
Document length comes from document entries, and a posting contributes one document to its term regardless of its token frequency.
The analyzer name and version are part of the projection identity, so changing the declaration stages a generation with the ordinary section backfill.
Vector projection identity includes the declared column width, the optional named embedding model and the cell and one-bit code recipe.
Spatial identity includes the cell recipe.
Typed spatial sections store the indexed point in the payload, with the same signed valid-time and expiry encoding as other ranked sections.
The spatial planner seeks the ordered place, the complete fixed partition tuple and the leaf ranges of the area's cell cover, and tests the exact spatial predicate against the payload before fetching a row.
Distance reads widen those leaf ranges in rings until the page is settled; see [spatial](spatial.md#typed-point-seeks).
Referenced non-null backfills enter the typed projection identity.
An index staged for a column introduced by the same definition retains that column's declared type and backfill without adding the column to the committed definition.
Apply and repair use the staged backfill for that new field, and activation adopts the section identity computed from the same field declaration.
The same apply and repair function derives document and term entries, including the valid-time slice in the key and expiry in the payload.
A partial update retracts the intersection it supersedes, preserving the predecessor's contribution outside that slice.
Point-in-valid-time statistics sum signed contributions directly, while an interval selects versions with a nonempty net intersection.
The text ranker takes one repaired section view per partition of the selected places at the admitted cut.
It sums document counts, lengths and per-term document frequencies across those views before scoring any matching posting.
The same views supply the postings, and the ranker orders the results across partitions using the combined corpus.
`RankedSectionSource` binds one logical place to its admitted `IndexRead` at the pinned cut.
`TextRead::statistics` and `TextRead::score` take that source, and `combine_statistics` builds the common corpus for `finish` to merge and page.

The passive `index::witness` matcher consumes a complete authorized commit of signed entries.
A membership dependency admits its own ordered interval and fixed valid window.
It decodes the destination from the declared ordered column and hydrates the registry row by its storage key for label admission.
It nets both signs by member independently of the data summary, weighting each temporal sign by its overlap with that window.
A total's live matcher also includes each admitted kept count recorded at that commit's exact time once per selected place and projection.
A candidate change must meet its key range.
Vector pages record the flat candidate ranges and their section identity.
Section-served counts, groups and totals record their signed ranges, including when those ranges contain no entries.
Fuse keeps a dependency for each text, vector or spatial distance component at the same commit, under that component's table and projection.
It orders fused hits by descending weighted reciprocal-rank score, then ascending table, place bytes, row ID bytes and effective valid-time start.
Place and ID identify the stored row across owners, and valid-time start distinguishes the effective slices visible at a cut.
The origin records the commit shared by all rows it wrote.
Text corpus changes fold independently of the hit predicate, with assertions and retractions summed across the commit.
A published text witness rechecks for an admitted posting change or an advance of a scoring axis it named.
The R27 and R50 statistics publisher is a passive section-state transition over a place's complete signed corpus changes, with separate state for each scope label.
It holds its published document count, total length and frequent-term frequencies while each corresponding live value differs by at most `max(1, floor(epoch_value / 64))`.
The average length bounds are the lower length over the upper document count and the upper length over the positive lower document count.
A zero denominator transition or out-of-band drift advances the affected axis at that commit.
A term with document frequency below 4096 takes its exact frequency from the admitted postings.
Section persistence and pinned reads use this same checkpoint.
Both uses take erase, generation and placement invalidations from the commit source without exposing erased keys.
The ranker subtracts the indexed contributions at edited keys and uses the projection's document analysis for the admitted staged replacements.
The reader point-reads each candidate on the partition that supplied it, checks the row filter, and returns the projected rows in score order.
Text pages stop after at most 128 hits and resume strictly after the last delivered hit, breaking score ties by id, place, version and valid-time start.
The cursor pins the cut and section generation and binds the candidate ranking before row projection.
The section and head purge surfaces cover text, including erased tokens in retraction keys.

Typed vector reads use version-exact signed sections for the flat generation, with the column's width fixed by the table generation.
Existing registry declarations with no vector options open with empty filter coverage and use the standard recall target.
The vector filter fields are part of the projection identity and the covered conjuncts run on the entry payload before a point read.
The read applies valid time, expiry, erasure, staged edits and row visibility, and computes cosine distance for eligible vectors.
The default mode requests approximate service at the declaration's recall target (0.95 when unset), with exact service for a small filtered population.
An approximate request with no learned place refuses above 256 passing vectors.
When a request combines learned and untrained places, it scores the untrained places exactly and caps each at 256 passing vectors.
An unrestricted approximate read opens the active model's sections at its pinned cut.
After activation the place owner pins that version and selects up to 1,024 visible vectors from its signed flat section by deterministic hash priority.
Up to 16 leave-one-out probes compare the learned lists with exact cosine neighbours from that held sample.
The next model-row commit binds the measured list budget to the activation version and unions the sampled units with the training provenance.
The router tree and signed section identity stay the same.
A calibration writes no lifecycle row and no row of the table, yet it changes how many cells an approximate read opens.
Live judgments, witness guards and answer guards therefore read it as a router change (`first_calibration`), and the change feed selects the watchers of its place (`changed_router_places`).
Explicit exact and label-scoped reads record exact vector ranges without router dependencies.
An unrestricted approximate read that fell back to the same flat rows still watches for activation.
A sample unit erase taints the entire generation and purges the model versions and their learned sections.
Its receipt key names the measuring database and the last restore in place, because a fork inherits the receipts of its parent and a restore keeps the receipt of a calibration that it takes back.
The writer makes the calibration its next router job and keeps the activation pinned through publication in the same maintenance pass.
If the activation cut has retired across a restart, the planner stages a new generation from a retained cut.
The angular separation of the remaining learned cells supplies a conservative cosine-distance bound, and the ranker certifies the requested prefix against that bound before returning an approximate page.
It uses the same fixed candidate selection for a continuation and refuses if it cannot certify that page.
When the required hit of the page is known, the refusal carries its distance as the threshold the omitted-cell bound must exceed.
The read witness retains each selected place's flat vector range, so an affected derived entry can invalidate the result regardless of the cells scored.
Witnessed guards also inspect lifecycle history for that projection and the admitted places, so activation or taint can conflict without a row write.
The explicit exact route and flat reads share the same candidate selection and ranker, and inspect at most 65,536 visible section candidates.
`VectorCandidates::statistics` counts inspected and covered entries per place under the same mask and covered filters as `VectorCandidates::score`.
The ranking pass point-reads those candidates on their owning partition before residual filters and cosine scoring.
The answer reports the requested mode, whether scoring was exact, the bound on omitted distances, and the number of eligible vectors scored.
Flat vector entries use the same section and head purge surfaces as text.
A learned generation requires a place-owner log write, coverage and activation at one cut, and a retraining and retirement obligation on erasure.

SQL index claims read the same signed section model and mask erased versions until the erasure rewrite replaces their section objects.
Ranked SQL uses the pinned owners' declarations, statistics and routers and refuses an owner whose pin is absent or expired.

The `VectorUncalibrated` refusal window is one logical cut, the generation's activation cut while it is still the reader's applied head, for approximate reads above the small-population bound.
Later and historical reads without an applicable curve can use the generation's learned cells under the independent distance certificate and the same work bound.
`VectorWork` reports a work refusal or an uncertified continuation and carries `expected_calibration_bound` when the required distance is known.


## Published text statistics

R27, R36 and R50 publish independent document count, total length and frequent-term epochs for each text projection, logical place and R18 scope label in the authenticated head's `TextEpochsSnapshot`.
SQL and typed text projections share the corpus checkpoint, publisher and per-read label partition budget.
The SQL scorer admits its captured places together under one budget and combines their statistics before scoring any candidate.
SQL apply groups signed corpus changes and valid-time boundaries by the row's canonical place key before updating a label checkpoint.
An owner carries those same keys at handoff.
SQL erasure drops the affected place's epoch history and the signed corpus supplies exact statistics until publication resumes.
An address in `TextEpochs` holds the place in clear, so it goes once an erase leaves nothing that counts there (`install_erased_text_epochs`) or, without an erase, with the first commit after it has counted nothing for the readable window (`retire_resting_text`), and a label's partition goes with the last version under that label (`PlaceEpochs::drop_emptied_labels`).
A definition that ends a text projection forgets all that is held of it (`ended_text_sections`).
Without a checkpoint a read at any cut is exact, a witness that rests on one is stale, and the next write counts the rows of the place.
SQL uses each partition's deadline timeline for tagged valid-slice boundaries and checks those boundaries against its statement valid clock.
Reconciliation folds the difference between the due partition's new image and its previous live state under the ordinary drift rules.
Unlabelled rows occupy their own partition.
The ordered transaction stage and replay derive the same signed commit and fold both signs by their own source version's label.
A checkpoint holds the live corpus and the epoch selected at each retained cut.
Each retained axis value and live image keeps its owner clock as sampled, independently of other axes.
New typed place checkpoints also retain numeric source histories keyed by the exact row version, with the same private label and term identities as the aggregate.
The source history and label statistics fold the same signed entries at each ordered cut.
An ordered single-owner typed write carries the cut-bound numeric transition in the authenticated transaction section `rtdb.fold.TextWriteUpdates`.
When publication needs a new baseline, the section includes its numeric predecessor image and the signed successor changes.
Replay consumes those changes at their maintained projection while deriving the signed posting entries normally under the current mask.
A whole-place replay copy retains an update only where the recipient owns that whole place.
Split owners require cell-scoped evidence before they can consume a transition sourced from a single owner's complete place image.
Retractions end the live contribution while preserving numeric before-images for retained samples.
The encoded checkpoint carries those histories across reopen and place transfer.
On restore the checkpoint clips the histories at the restore cap and incorporates the re-seeded source image.
The R51 numeric fold applies each subtraction to one axis and an inclusive interval of sample versions.
Each interval updates at most two paths in a persistent radix tree, and the subtree minimum detects underflow before publishing a change.
The signed live transition then uses the ordinary drift and denominator rules.
The checkpoint encodes the corrected sample values and their original clocks in version order under the existing wire format.
The `rtdb.fold.TextEraseCorrections` owner section carries sample intervals and the signed live and deadline deltas at a specified erase cut.
The correction port checks the database, version and clock against the applying head and resolves only the named projection and place checkpoints.
For a source-backed checkpoint the owner resolves numeric corrections from the exact retired version histories and the cut's ordinary source edits.
Each history image contributes only to samples from that image's cut through the cut before its next image.
The durable evidence binds source retirement and numeric subtraction together, and apply checks both against the predecessor before installing the corrected checkpoint.
An ordered single-owner typed erase resolves its whole-row or exact-version subjects through the retained checkpoints indexed by the named locality.
The shard decision binds these corrections to the writing owner's share, and the replay port attaches the authenticated section before apply.
For a shared text place, the correction carries only the cell owner's source transition and an empty map of place label partitions (SHARD-v2 R57 §3.1, R51).
The fold applies it to that owner's own partial and records the signed sample correction owed to the anchor.
An unplaced aggregate checkpoint without owner partials can replay numeric evidence for its own projection and place at the bound cut.
The inherited-mask evidence port takes a newly reflected ledger suffix and resolves its whole-row marks and exact versions through the same retained identity directory.
The port reports all affected tables so the mask carrier can account for any checkpoint whose numeric source history is unavailable.
Changes from ordinary writes to a corrected place join that place's correction before publication.
Replay verifies the set of retired versions against the same erase subjects in the ordered transaction.
The source-backed path keeps its original sample identities and avoids a corpus scan.
Aggregate-only checkpoints still require the legacy erase path because they have no source-version before-images.
When an erase transaction carries that admitted owner section, replay uses the signed evidence for the named places and still stages its posting entries.
The recorded transition includes any ordinary writes to those places in the same batch, which prevents double subtraction and intermediate publication.
Restore, snapshot reopen and place handoff carry those clocks with the corresponding values.
Pre-clock checkpoints preserve their existing sample versions and leave their clocks unknown.
Label identifiers and frequency axes use private lineage-keyed digests.
The root holds the epoch history independently of posting file flush, compaction and repair.
A restore clips that history at the cap and seeds live drift from the surviving rows before the first successor update.
A root predating admission of the epoch schema has no published corpus.
A root that admits it must authenticate the checkpoint section.
An axis advances when it drifts beyond `max(1, floor(epoch_axis / 64))` or a scoring denominator crosses zero.
A term enters publication at `df >= 4096`, where the drift allowance reaches 64 postings, and leaves publication when it falls below 4096.
With full row access, BM25 combines the label images and counts rare contributions exactly from the matching signed posting ranges.
When the combined df exceeds the independently published document count, inverse document frequency uses df as its corpus size.
The bounded staleness is on the integer statistics inputs, as specified in `spec/index.allium`.
The same witnessed guard and live matcher observe posting changes and advances of the scoring axes named by the read.
The witness also binds a digest of those axes' effective values, so correcting an original sample invalidates evidence sealed for its earlier value at the same publication version.
The private witness encoding is `rtdb.witness\x05`, and older seals require a fresh read.
The witness has no epoch dependency for the exact rare-term contribution.
A ranking with full row access can combine up to 64 place and label partitions before falling back to exact statistics.
Label-restricted ranking, private overlays and valid-time tables use their exact admitted signed corpus.
Restricted ranking refuses with `Unsupported(row-visibility)` if the exact corpus cannot be opened within the read budget.
Each label partition records its earliest physically held expiry at each retained cut.
Signed updates share untouched label checkpoints, deadline counts and retained minima with the preceding head.
Pruning a changed deadline timeline retains its baseline at or below the floor and every later minimum change.
Once an admitted expiry is due, the read uses the exact admitted corpus until the sweep folds the signed retractions.
The row-expiry sweep uses the same drift and denominator rules as other signed changes.
A new projection or place without a checkpoint uses its exact corpus until its first publication.
The same publisher runs for maintained staged projections and seeds a cold place from the staged projection's covered corpus on its first signed change.
Activation retains that projection's checkpoint independently of the replaced projection.
On a non-temporal table, scoring, bootstrap and matching select the physical from-commit slices current at their cut or commit.
At an addressable typed erase the fold discards the place's previous images, then initializes the checkpoint from the surviving staged and retained histories under the new mask.
A loaded ancestor mask ahead of the installed fold disqualifies the published corpus for affected tables.
The SHARD seam is the per-place `DbHead::text_epochs` and `install_text_epochs` checkpoint and the pinned `SectionSource::text_statistics` port.
A place transfer has to carry its label directory, published histories and live replay checkpoints alongside the signed sections, and expose permitted epoch advances with the owner's ordered evidence.
