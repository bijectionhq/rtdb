# Read subsystem

The typed adapter binds each page to its request in `typed::read_admission::Page`.
The reader supplies the resolved selector, table order and witness mode, then binds every answer to its query and supplied continuation before releasing the batch.
A checked slot can decode native rows or leave the original buffers to a columnar reader.
The columnar reader must still apply the typed row and page rules as it consumes the stream.
Only the issuer can open sealed tokens. Matching the public cut and selection does not authenticate their opaque contents.
The reader still owns transport completeness, certificate and scan coverage, resource limits and evidence custody.

The R103 evidence on a single-owner Read or Changes page is the maximum of the owner register at the delivered cut and the captured family mask's stamp contribution.
The same evidence accompanies derived witnesses and live witness invalidations at their observed cut.
The owner register is coarse across the owner's places, and a captured family mask contributes its committed stamp maximum in this single-owner tier.
The stamp is server-trusted metadata alongside the cut and its certificate.
Live, speculative and sealed point reads carry this maximum even when the row is absent or masked.
PlaceCensus joins the captured Home observation with the register and mask of each pinned owner.
Read and PlaceCensus preserve the maximum collected before a refusal, in-band or in the typed gRPC status, independently of optional work reporting.
An empty read set has an explicit zero maximum.

Spec: [read.allium](../../spec/read.allium) · Lean namespace: `RTDB.Read` · Crates: `rtdb-database`, `rtdb-typed-memory`, `rtdb-fold-persisted`, `rtdb-query`, `rtdb-query-scan`, `rtdb-query-operators`, `rtdb-session`.

## Private transition observations

The hosted payload includes the writer and incarnation for every response, including a closure lookup.
The caller checks them against the returned baseline or requested predecessor, except when the source reports a replacement.
The signed hosted payload pairs the capture with the erasure admission fingerprint, writer identity and retirement frontiers of that same protected read.
An admission remembers the timed head and revision together and refuses later pages on any mismatch, even with no local commit.
The standard delivery guard protects the transport only.
An independent destination also needs an [enrolled publication hold](history.md#hosted-publication).
A retired-unit cache miss schedules the missing lookups and returns `ErasureBehind` on the wire.
The custodian sees `ClosurePending` and retries without advancing or collecting the predecessor.

The [typed observation engine](../../rust/crates/typed/src/replication/observation.rs) owns baseline, continuation and erasure reconciliation.
A custody owner names one to 256 distinct application table and place pairs.
The engine sorts them and uses a separate place grant for every row query.
Each source tip binds the database, writer, birth when known, exact ancestry, selection, catalog, position, time and the units of retained images.
An owner replacing its population carries dependencies from older images that still exist in its custody.
A tip is a private checkpoint and grants no read authority.
The owner must keep its own accepted checkpoint and prevent rollback or substitution.

A continuation opens the predecessor before returning a heartbeat or suggesting a shorter interval.
Changes include both images of a replacement, a full catalog on change and a turn even at positions with no selected edits.
Collection, invalidation, replacement and budget exhaustion have distinct outcomes.
Reconciliation intersects the caller's dependencies with the admitted closure, including retired unit runs.
It may outlive collection when the durable birth matches.
A missing required opening or unresolved ledger lookup refuses the request.

The [embedded adapter](../../rust/crates/typed-memory/src/durable/transitions.rs) keeps the owner guard through publication and may narrow comparison to changed addresses.
The [hosted writer](../../rust/crates/database/src/serving/observations.rs) compares bounded pages from one admitted head and carries the ordinary read delivery guard.
The writer and [adapter](../../rust/crates/adapter-server/src/data/adapter.rs) report resource exhaustion for an oversized capture or wire image.
An invalid selection and missing evidence keep their own refusals.
The hosted Data.ObserveTransitions call requires a writer epoch and an exact birth capability with unrestricted Read, ReadProtected and Export rights.
The signed access must permit shape and export.
The pool signs the complete request including a fresh 32-byte client challenge and the exact answer bytes.
The [capture](../../rust/crates/typed/src/replication/observation.rs) includes the observed timed head even for a shorter prefix.
The receiver checks continuity, dependency retention, each turn and the exact target against this request.
A publication source holds release authority through a synchronous callback.
The local implementation uses the admitted owner guard.
A hosted client additionally requires current authority from the installation after authenticating the response.
[`rtdb-client-api::archive`](client.md#archives-and-replication) is the facade over both, for a custodian outside RTDB.
Loss of that authority preserves the checkpoint and cannot establish a history gap.
Verify against the admitted cell, pool and signer activation before decoding.
This statement authenticates what the serving pool said.
It does not prove execution against an independent copy of the log.

The wire carries bounded JSON request and answer values, with at most 2 MiB each.
A hosted request allows 64 turns, 1,024 catalog or row page reads and 256 KiB for selected images and catalog changes.
Larger requests can require a narrower selection or an earlier target.
The hosted reader requires Home frame openings and a place-governed table without partition placement.
Inherited cuts, unavailable exact frames, placed streams, instant series and expiring tables are outside this path.
The [differential scenario](../../rust/crates/host/tests/typed_engine_equivalence.rs) compares a seated writer with the embedded reader, including erasure after a suffix.

## Embedded relational statements

[Statement](../../rust/crates/typed-memory/src/memory/relations.rs) owns a passive execution over a borrowed database head with an explicit authorized set of places.
Its caller binds names, computes authority and chooses which result to present.
A [join order](../../rust/crates/typed/src/query/join_chain.rs) is reusable because it contains only key relationships, independent of literals and protected statistics.
The statement admits each typed id-ordered page and uses its remaining operator headroom as the page ceiling.
A retained detail view carries its original places, erasure family, epoch and cut.
The caller establishes predicate implication before choosing a filtered view as its source.
[JoinTraversal](../../rust/crates/typed/src/query/join_traversal.rs) holds the materialized partners and walks bounded base windows.
Group requests consume terminal pairs directly without retaining the product.
A bound scalar residual runs on each admitted terminal tuple before the statement retains it or pushes it into a group.
Only true passes. An input prefix cannot precede a residual. Fallible operations preserve the checked tuple expression's evaluation order.
The [row finish operators](../../rust/crates/typed-memory/src/memory/relations/finish.rs) admit integer, text and Boolean scalars and reject incompatible operands even for empty inputs.
They retain projected columns with leases and charge scalar scratch to the statement.
A SQL window stably orders each partition by a non-null integer key and scatters results to the original row ordinals.
Equal keys are peers. Ranking counts preceding rows or peer groups. Navigation uses the same [partition targets](../../rust/crates/value/src/window_target.rs) as columnar execution.
The through-current-key range frame advances the ordinary group accumulators once per row and narrows exact integer sums once per peer group.
An out-of-range answer refuses the window. This ordered, occurrence-preserving frame differs from complete-row deduplication and compacted rank.
A [shared account](../../rust/crates/typed/src/workspace.rs) funds the retained relational state until the answer drops.
A mount resolves table definitions from this frozen head through `place_relation`, which requires visibility by place.
The caller selects permitted fields and indexes from the returned definition.
The passive `ResultOrder` charges ordinal storage, borrowed sort keys and stable-sort scratch to that account, then applies offset and limit.
The caller separately funds presentation and materializations retained beyond a statement.
These results provide no watch observation or replicated certificate.

## Admission of projected answers

[Series admission](../../rust/crates/typed/src/query/series_admission.rs) shares selection, cursor parsing and the exclusive sample endpoint with execution.
A present-time read can cross the horizon once per address, including across pages.
A client can check the digest pair and last sample, while only the serving database recomputes the digest at the requested cut.
[Page admission](../../rust/crates/typed/src/query/page_admission.rs) checks rank ceilings, aggregate order, arities and expiry windows.
A caller supplies value representability and checks issuance and disclosure after projection.

## Admission of strict scans

[ReplyVerifier::strict_scan](../../rust/crates/adapter-api/src/evidence/certificate.rs) opens the signed pool selection and verifies the writer and cursor cut for one physical page.
[ScanRequest::admit_page](../../rust/crates/history/src/certificate.rs) checks the frame, original request, incarnation and coverage before issuing an immutable continuation at the next cell.
A consumer holds that value with the opaque transport cursor for the lifetime of the read.
It checks the returned rows against its own projection and disclosure rules before publishing the next hold.

## Admission of ranked answers

A maintained watch receives an explicit `RankedChangeEvent::DependencyChanged` in the commit group where its interpretation changed.
The caller selects the dependencies. The [ranked state](../../rust/crates/typed/src/maintained/ranked_state.rs) requests a refill for this event independently of the physical name of a table.
A schema edit of a watched table and an erasure retain their own invalidation rules.

The [native answer rules](../../rust/crates/typed/src/query/answer_admission.rs) govern vector coverage, fused ranks and join continuation.
A scorer can report coverage without a physical observation.
A transported report must also pass `VectorServed::observed_page`, which requires a route and permits a prior approximate page only on the router.
The receiving client checks `VectorServed::answers` with the original recall override and closed distance ceiling.
A finite omitted bound equal to the ceiling leaves a possible tie, unless the bound is the complete cosine range.
`JoinCursor::admits_progress` checks the next probe and left boundary after the consumer has admitted the individual ranked pages.
The consumer still authenticates the cursor and checks the requested projection, reader scope, dependencies and disclosed rows.

## Co-located binary frames

[RTDBAF01](../../rust/crates/value/src/aligned.rs) has one builder and parser in `rtdb_value::aligned`.
The [adapter visitor](../../rust/crates/adapter-server/src/protocol/pages.rs) validates the whole immutable lease before the first callback.
A directory end excludes padding even when the final data byte is zero.
A valid slice can still fail the caller's value grammar.
The local origin position identifies neither a database nor a read cut, so the surrounding read must supply both and retain its witnesses.

## Delegated scan commitment

`ScanCursor::open` pairs each request with the coordinator’s confined partition.
`evaluate_fragment_batches` rejects overlays, a different system cap or missing matching transaction evidence before opening the worker scan.
The position, statement, lineage, scope, portable predicate semantics and faithful peer/IPC implementation remain common inputs to the answer law.
A peer that lies about an empty queue can suppress rows.

`ScanParts::next_batch` starts the peers together and drains in prefix order.
`Fragment::answered` handles both dispatch and reply errors before any batch of that prefix escapes.
A decline or ordinary unavailability selects local execution, including a basis miss.
Definite erasure, retirement and decode errors propagate.
The first pull consumes the dispatch, leaving a failed cursor on cancellation.
After decode only the remote queue remains, even if empty.
Dropping the unused partition releases its references, while returned batches keep their own backing and the cursor keeps its scan permit.
Cancellation cannot certify that peer work stopped.
A stalled first prefix can block every later prefix even after their replies arrive.

`Query.DelegatedScan.projected_capture` composes occurrence coverage and projection with the same private-miss rule used by `SharedPlans`.
`successful_settlement` includes successful answers only, since a definitive failure can replace success.
`restart_iff` compares the ordered prefix, all subsequent polls within a live CPU window and all ordinary fresh-child reservations at fixed capacity.
An extra event, a positive debit or one retained byte separates these histories.
Admission and deadline observers can also distinguish a stalled reader or a later sample.
Private numeric execution can discard an unexported accumulator under the same answer rule.
A buffered or direct write already issued to storage has an outstanding completion and possibly a barrier even before a caller sees a reply.
Silence at that caller cannot authorize physical replay.

## Indexed scan resource observations

The session node shares a scan gate across openings.
`ScanAdmission::admit_scan` samples the request deadline before touching capacity.
An exclusive cutoff at that sample wins over overload, even if a slot frees during the lock wait.
With one slot, each competitor can acquire and drop between attempts while every attempt sees saturation.
There is no queue or service bound.
A returning attempt needs the task and lock to run, and success requires room at acquisition.

`ScanCursor::open` charges a permit before normalization and reserves 4096 bytes plus label lengths before calling a side reader.
Its local guards unwind on failure or cancellation and move into either cursor on success.
`CandidateIids::build` separately reserves 256 + 16C bytes for C slots before building Arrow storage.
For a one-key offer a 272-byte ordinary scope suffices in isolation, while one byte retained elsewhere in a 272-byte parent prevents the same allocation.
Cloning the offer keeps its original charge.
A child refusal releases provisional parent bytes but can leave a higher peak and a refusal count.
Dropping the cursor cannot release backing still held by a returned column.

`Query.Controls.page_exact_iff` projects a sorted unique offer onto residual rows in traversal order, conditional on the other reads, allocations and authority checks succeeding.
It covers representable sizes, ordinary two-level budgets without competing changes, and measured polls in one CPU window.
The mask must cover every surviving occurrence, even if the answer is empty after filtering.
The limited `QueryCpu` checks before a poll and charges measured thread nanoseconds afterwards.
There is no per-instruction fuel guarantee or finite overshoot bound.
`MemoryAdmission.residual_gap` distinguishes two live balances by a common next charge and another poll.
Thus page-only substitution can vary work within available limits, while telemetry and future admission observers retain actual charges and window boundaries.
Neither spare capacity nor a completed pull substitutes for `QueryContext::reading` and the post-encode delivery grant.
A late response can fail despite a timely open, and transport loss leaves caller receipt unknown.

## SQL scan filtering

`ScanCursor::open` intersects a partition share with the requested IID range.
`plan::access::selected_ids` uses an identity disjunction only when it can bind every arm within the selection limit.
The key union can include collisions and repeated literals, so the SQL residual still checks identity.
A page spanning 1 through 8 and a worker spanning 2 through 9 each meet candidates {1, 9}, yet share no candidate.
`PageRange::confined` clips the path before either a point seek or a join probe and supplies the same bounds to resolution.
`SearchVisibility.confined_history` retains all events of every selected IID, including invisible replacements and erases.
An inverted source bound alone never permits a skip.
`PartitionScan::projected` intersects an exact index offer with the scan's own point set before selecting pages, including each `OrderedPartitionHead` window.
It retains points in the existing scan copy with one binary search per point and drops the Arrow grant, or keeps the funded Arrow offer when there are no point constraints.
For P points and C candidates this costs P binary searches over C keys plus at most P tree deletions, with no second intersection buffer.
`iid_scope` supplies the same membership test to path pruning and header resolution.
An empty intersection avoids opening base pages.
A recall-only offer that can omit a qualifying key cannot justify this exact path.
Without a reader the primary scan remains available, while a stale declaration or failed reader can refuse the scan.
`select_pages_impl` keeps temporal dependencies of possible matches, including newer pages that fail the content test.
A stored valid interval can split or be clipped, and a later page can supply the system end.
`SystemColumn::requires_resolution` excludes these comparisons from leaf and join Bloom pruning.
Rounded extrema tied with a strict limit require evaluation on the original cell.

`PartitionScan::resolve_task` resolves before winner visibility and appends each admitted fragment to its source group.
`FilteredScan::next_batch` evaluates the bound program on referenced columns and retains handles in sequence before gathering payloads.
`BatchFilter::next_batch` applies the stages after gathering, including the coordinator residual for delegated scans.
False and unknown both drop the occurrence, leaving its effect on older versions intact.
A mixed fragment predicate stays at the coordinator so a later portable conjunct cannot move ahead of an earlier guard.
An observed cancellation aborts the pull, including at a queued morsel or exhaustion.

An ordered SQL stock scan enters `ScanParts::Ordered`, which declines `try_filter`.
`ScanCursor::filtered` keeps the residual in `BatchFilter::next_batch`.
For a serial batch with the single predicate `stock > 1`, `eval_i64_scalar` compares signed values in 64-row words and clears invalid lanes before counting survivors.
`try_eval_predicate_selection_serial` drops validity and moves the funded values buffer into Arrow.
With a stable budget the peak for this mask is the larger of the truth allocation and the selection bound, since growth pays only their difference.
At 65 nullable rows with a null, 32 bytes of words grow to 265 bytes, so 264 free bytes decline and 265 suffice for the mask.
`ExpressionExecution` retries a decline with the complete bound program, whose bitmap and scratch alone require three selection bounds.
A missing selected source reads as null, while a bad source address can fail.
`RTDB.Query.ScalarTrace.stock_selection_exact` covers the ordered occurrence list at selection, assuming correct physical lanes, stable ordinary budget headroom, representable sizes, and the additional scalar evaluation peak.
Parallel scheduling, cancellation, allocation failures outside the budget, output gathering and candidate coverage are separate obligations.
For non-null signed keys, `ordered_stock_selection` takes the IID enumeration from the captured log and applies the cursor after selection.
It uses `OrderedIndex.indexed_mem` to identify authorized payloads and `indexed_eq_scan` to compare with the literal fold.
The physical premise is that each authorized live Int64 lane decodes to the value at that cut.
The SQL predicate does not register a typed transaction guard.

A read that exhausts the storage work for one row window returns `IncorrectKind::RowPageUnbounded`.
Both the binary error and the Data refusal retain this distinction from `InvalidPredicate` and from an oversized encoded page.
The analytical reader reduces its page only for an admitted byte or message bound.
Error wording, diagnostic codes and unsupported features cannot select the row-window outcome.

`PredicateSelection::settled` derives cardinality from the logical Arrow bits, including the slice offset and short final word.
The scalar evaluator maps unknown to a clear bit and compressed selection checks the emitted length at construction.
An external evaluator still has to return a mask of the requested length.
`run_morsels_ordered` needs one result per range unless an error stops the workers.
A soft miss occupies its slot while the other ranges finish, so a later hard failure can still refuse the pull.
Only complete success releases ordered output to the cursor, including successful empty groups.
Otherwise the caller discards the speculative results before retrying the original input or returning the error.
For M ranges this can finish all M attempts before fallback and retain O(M) descriptors plus their funded buffers until the join.
`SearchVisibility.morsel_resume` preserves the ordered prefix and suffix with an independently fallible fallback.

For a single UTF-8 equality or case-sensitive literal prefix, `TextPredicate::select` uses each resolved operation’s dense put offset.
A later delete can leave the same physical text in the batch while removing its handle from the group.
`IndexBatch::compressed_text` retains one funded, non-null string column per batch, so identical codes in different batches can denote different bytes.
`FsstSymbolTable::visit` feeds the same symbol slices and escaped bytes to decoding and comparison.
Comparison keeps an unmatched literal suffix or a mismatch and validates through the last token in either case.
This costs one pass through every selected occurrence’s encoded bytes with constant comparison space and one bitmap bit per occurrence, including repeats.
It trades early exits on mismatches for full stream validation and removes literal encoding and crossing tables.
A missing offset, malformed token or denied allocation discards the speculative mask before any handles are removed.
Ordinary gather and the bound program can still fail.
`RTDB.Query.EncodedText.compare_decoded` covers arbitrary tokenizations and `grouped_comparison` applies it to the covered source groups.
The correspondence of the immutable Arrow cells to the encoder input, budget admission and cancellation remain production obligations.

`RTDB.Query.SearchVisibility.filtered_fold_exact_iff` characterizes complete selection over ordered history.
`filter_exact_iff` characterizes occurrence-preserving pushdown and `projected_fold_iff` requires each planned slot to have succeeded as well as coverage of true visible rows.
`identity_fold` derives coverage from literal membership and forward row keying, without needing injectivity.
The plan supplies the slot count independently of returned pages.
A short grouped read refuses, while a failed speculative allocation may instead lead to a funded individual read.
`prune_older` uses a trustworthy upper timestamp and preserves ties after the scan has identified a history-covering anchor.
Physical inventory, the anchor test, complete index producers and the correspondence of decoded headers to ordered history remain separate obligations.
`active_groups` uses the enumerated slot of each handle, preserving repetitions even when source values coincide.
Ranges follow the scan plan, but pages holding A,C and B can deliver A,C,B within a range.
A global sort requires an ordering operator or an ordered access contract.
Filtering costs one evaluation per reached occurrence per stage and linear selection space per batch, in addition to retained task pages and queued batches.
Tied bounds or omitted pushdown can require all pages and the full projected fragment.

## Historical partition ownership

The [transaction boundary](transaction.md) retires the split interpreter.
The [catalog](catalog.md) and its authenticated admissions determine whether the aligned Home log can supply a historical read.
For a surviving database cut the single owner covers Home separately and every cell in [0, 2^64).
A logical placement column changes the row key but creates no additional ordering authority.

`read_prefix` checks the root database and rejects retired admissions on both sides of a speculative read.
`stage_decided` compares the actual predecessor metadata by reference and checks the transaction basis before queueing.
`speculative` takes the remaining queue after its cached prefix and the metadata of the last decision.
`require_extension` compares database, version, the last restore marker (including an evicted one) and the last staged transaction key.
`Snapshot::with_staged` checks each predecessor against the visible basis.
A restore to the original version can preserve that version while changing the masks, so a staged continuation across its marker refuses.
No historical copy of the owner's map is stored.
Admission scans the schema inventory and the extension adds constant work to the existing staged traversal.

`Partition::require_pinned` serves only the whole filtered read, including for Home tables and empty scans.
Consider two candidate histories where owner 2 holds a cell today, either continuously or after taking it from owner 1.
The same current lease and range give different owners at the earlier cut.
An epoch-bound publication at that predecessor and continuing protection of its files would be necessary to select a moved share.
No such producer exists here.
The pin cannot relabel a read or change its cut, and a lease error remains observable.
An interrupted candidate grants no new read or retirement authority.
A held read retains its captured metadata and masks, subject to the existing floor, erasure, storage and delivery checks.

## Tenure fences

`Data.ReadFences` routes Read to the current writer and captures the committed register at a single head.
Each page reports the head, incarnation, sealed ranges, current confirmations, stamp floor and highest retained stamp.
Point entries in the selected namespace resume strictly after the previous page's last key.

## Binding minting addresses

`Data.Place` opens the placement of a canonical typed row key from the catalog.
An exact `rtdb.unit_bindings` key can use its logical place's Write grant to open the prefix for sealing a proposed unit.
The response contains the same cell, unit prefix and advisory owner as the usual Read admission.
The request does not read the binding, its unit or its erase state.

## Retained place census

`Data.PlaceCensus` selects one typed table and requires complete row-read authority for that table.
The call requires Read and ReadFootprint under the exact database birth and checks its named writer epoch.
The hosted and embedded Data service uses the captured `HostedDatabase` and its custody delivery gate.
The in-process `rtdb_typed_memory::memory::MemoryDatabase::place_census` uses its retained state and the caller's admitted read scope.
Both pass their indexed occupancy to `rtdb_typed::place_census` for keyset pagination, continuation validation and terminal witness construction.
A fork contributes retained puts inherited through its birth cut under its filter, plus its own retained puts through the census cut.
Each page reads the occupancy index at the opening page's cut and resumes strictly above the last place key.
The unplaced hosted reader visits one persisted run at a time and merges them into a frontier of at most the page size plus one distinct place.
It can skip the rest of a sorted run above the frontier and still checks coverage of every other run.
The continuation is authenticated under a database read-token key and binds the table, effective read authority, incarnation, erase state and retained file inventory.
A change to that inventory, including a flush of the table, requires a fresh census.
A continuation may choose a new page size between 1 and 256 places.
The final page, including an empty one, returns a seal for the whole table selection that Submit accepts in `Guard.witnessed`.
The census reads the admitted local postings and returns the selected logical places.
The continuation and witness bind the mounted files and census erasure state.

`typed.place-census-held-ranges` adds R81 to the same RPC through `PlaceCensusRequest.pin_id`.
The id resolves the authenticated principal's live R76 feed pin and identifies its original enrollment, which renewals preserve.
The first request opens at the confirmed head or a retained cut at or above the hold's lower version H.
Each continuation reads the freshly confirmed head and resumes exclusively by the prior place key.
The cursor binds the hold enrollment, selected table generation, incarnation, effective row scope and erasure state.
File inventory, flush and compaction do not enter that cursor.
For a page at C, each place in the page's passed interval occupied at any admitted version in [H, C] has a retained unerased posting and is reported on that page.
The occupancy index may also report still-retained puts from before H.
The page passes through its last emitted place inclusive, or through the end of the keyspace when no continuation remains.
It carries an independent `range_witness` for that interval, including an empty final page, so results can be consumed page by page.
The shared frontier keeps the smallest distinct keys up to the page size and one lookahead while each admitted run is visited and released.
An R81 traversal keeps no census results or snapshot across requests.
Hosted unplaced and embedded serving use the same held-window and range-witness model.
The cursor does not bind file inventory.

## Scope and invariants

`rtdb-fold-persisted::read` captures an immutable `ReadCapture` at one admitted cut carrying `Basis`, `CensusRegister` version and digest, and readiness verdict (`Regressed | Writable | Fresh | Replaying | AtCut`).
`rtdb-database` owns the serving handle, read selectors, change feeds and the `DatabaseFiles` contract used by native reads, including reads of enrolled exact-basis replicas.
Temporal resolution and index derivation order row events at one system time by transaction version, then by ordinal within the transaction.
Within one authenticated partition, `EventHeader::precedence` assigns bucket zero to unpositioned commits and buckets 1 through 2^64 to signed transaction IDs in increasing order.
The ordinal is a separate 64-bit limb, since packing both domains into 128 bits would alias the minimum transaction and a commit without a position.
`Core.Temporal.positioned_earlier_iff` embeds these limbs into the fold's natural ordinal without a page-local counter.
`positioned_pages_iff` includes the cross-page comparisons, and `compacted_positioned_fold` needs the retained marker in admission.
The heap may order multiple physical occurrences by source, but replay into an already advanced basis resolver refuses a repeated coordinate.
Restart from the same captured version with fresh staging or resume strictly beyond the last processed event with the full resolver state.
Version admission precedes time admission for tied instants.
`positioned_delivery_before_deadline` still requires a fresh keeper judgment for a missed touching erase.
A missing manifest key under live coverage is a fault, while release of the last session root, session termination and a replacement database incarnation have distinct refusal paths.
A primary SQL scan takes its label declaration and committed assertions from the captured version, while continuing to apply admitted erases.
History selects the applied Home version and supplies its recorded data time as an option.
`ReadCut::order_time` stands beside it: the latest clock of the head that answers (`DbHead::read_order_time`), never below the recorded time.
A client judges expiry at the later of it and its own clock, because an in-place restore lowers the recorded time and not the order time.
It is computed from registers that the head image already holds, so a reopened head answers the same time.
`ReadPage`, `PlaceCensusReply` and the native `QueryTrailer` carry it as `order_time_micros`, and the embedded store as `MemoryRead::order_time`.
`HeldRead` passes the same `AdmittedCut` through the session to `DatabaseSnapshot::admitted` for binding and `opened` for statement execution.
`HeadState::make_resident` replaces the snapshot through `with_snapshot`, preserving the captured metadata even if a writer has advanced.
`read_prefix` derives `RowPrefix::Whole` at or above that metadata's row-fold version on each committed open.
A later applied control record does not advance this boundary.
An earlier cut selects `RowPrefix::Capped`, which always bounds row visibility by version and bounds it by system time when History supplied one.
Snapshot still checks a supplied time cap against its history floor and transaction head.
SQL and typed index declarations, generations and router projections use that version when reading a pinned owner.
A statement reads a `rtdb-query::capture::ReadCapture`: `Committed`, a default database present by construction beside any others, or `Overlaid`, exactly one database read with a writer suffix or a transaction's own writes.
The admitted selection retains the database and version alongside one checked temporal basis.
Its cut time can be absent while the observed horizon already includes erasures.
Two versions at the same time can select different declarations, and control records can advance the log without changing the last data time.
A Home `DatabaseCapture` takes its coordinate from its filtered `Read`.
A session's `TransactionCapture` holds the single `DatabaseCapture`, weak attachment and shared claim recorder.
`WriterBatch::read` layers the buffer over its base snapshot, preserving the fold metadata and mask identity.
`with_transaction_segments` installs the key and cap even for an empty segment map, where inspecting the newest row would give the wrong clock.
`PlacedWrite::capture` takes the statement clock from that key.
Replay validates the installed cap and derives the guard from the same read before handing a whole partition to Query.
The private transaction ID cannot replace the observed fold position for invalidation, and a fresh recorder would omit the previous statements' predicates.
Query moves the Home read into one whole partition and retains shares and owner pins at the scan boundary.
An unopened catalog consults its admission for the basis, whereas an opened or narrowed snapshot retains the basis without reopening authority.
The statement cap can fall independently of that basis.

`open_captured_context` checks the producing attachment before building the guard.
`HeldQueryDelivery::new` takes the name, weak reference and tenure from that attachment.
The name and tenure survive expiration of the weak reference so a same-tenure reopen can deliver.
A new tenure at the same name and cut cannot.
A log guard observes the held head and family masks, while a transaction guard uses the batch base even after private writes.
Release still checks current placement, erasure and lease validity.
The retained row source and delivery observation have different lifetimes.
The source guard holds the catalog generation through the last scan poll.
A timer ready with the scan wins, and a poll that crosses any source cutoff or cancels either owner discards its result before materialization.
A lazy delivery holds its own view through transport.
A completed materialization can drop the catalog while retaining the original cutoff and the guard for fresh release.
Neither can undo an earlier socket handoff.
A reopened attachment must continue the placement and supply the same restore line under [the held erase judgment](erasure.md).
A restore back to the selected version still changes that line.
A successful open cannot renew an expired grant.
A narrowed SQL capture selects the admitted partition itself and retains its exact share, including when another share uses the same snapshot.
A scan reader receives that partition and reads its row snapshot at the admitted cut.
The ordered row seek resolves nominated keys from their live and persisted histories.
Embedded `RowMap::insert` publishes the same immutable `EventList` to the ordered tree and full-key point bucket, including after positional purge.
A split redistributes only the old bucket that folds the new slot, under the retained hash seed.
The old root still needs the applicable erasure mask.
`Read.Visibility.Primary.batch_history` relates full-key replacement and distinct nominations to the original sequence of requests.
This relies on complete publication at one cut, sound sealed bounds, and an unambiguous physical IID within its table and lineage.
A hash bucket collision is harmless because the map compares full keys.
Distinct entities sharing a physical IID would require independent identity evidence.
`Reader::open_history_files` refuses an orphan file before a projected probe can report absence.
Direct IID work counts located live headers and distinct decoded page rows, including pages settled in flight.
`restore_order` charges each additional retained copy before cloning.
The read keeps its authorization, witnesses and negative dependencies through aligned projection, including when a hidden winner yields no document.
Typed live relations and their unit posting relations maintain an ordered binary identity directory at append.
An ordered binary seek merges its live key ranges with candidate file bounds and stops at its requested limit.
Unlimited seeks resolve settled histories in bounded batches.
It omits a history page when its sealed system-time bound is strictly older than the terminating version of every nominated IID the page could contain.
The IID, place and system-time bounds apply to key history resolution, and a page outside the valid-time window is still read there, because its versions end or start the slices the window shows.
The seek still uses key bounds to determine which pages can nominate an additional row.
A bounded binary row window uses the snapshot's live key directory and the same authenticated file bounds for forward storage-key seeks.
Every nominated identity counts against the window, including one with no surviving version at the cut.
Exact binary point seeks on typed tables derive their physical IID, prune non-matching tries and leaf pages via IID bounds and authenticated per-leaf membership blocks, and resolve directly from history pages newest-first across runs without decoding a nomination pass.
A read at an older cut leaves out each page whose oldest system time is after the cut, and examines no live header that the cut does not admit, so the versions written since cost it nothing of its allowance.
Live nominations, retained history versions, and examined live history headers each have a limit of the page size plus one default trie block.
The rows of each persisted block read count toward a separate allowance, scaled to the page limit and clamped across IID-partitioned leaf blocks.
A window whose allowance is spent ends after a key that it gave out, and does not refuse.
If it gave none it reads on until one settles, with a bounded number of waiting keys: it gives up the last ones, and the next window finds them again.
That can take one pass over the blocks of the range, so the read cooperates with its deadline between blocks.
`typed.primary-rows` opts into `Query.primary_rows`, which uses the same evaluator for embedded and hosted reads.
It reads explicit places in storage-key order or considers the table's entire key interval as one range.
Its resume is a binary storage key with an extra valid start for a valid-time table.
The resume is exclusive and independent of the retained cut, so an exact read can repeat the sweep basis and a head read can advance it.
The evaluator considers at most the requested number of identities and one lookahead.
A page ends early only for a reader who may see every row of the table.
It resumes after the last key that it looked at, with `i64::MAX` as the valid start on valid-time tables (`typed.rows-end-early`).
A page for a reader whom a label restricts reads on, one window in memory at a time, until it is full or its ranges are read.
Its cursor names the last row that it shows, so neither the cursor nor a short page tells of a hidden row.
Such a read can take as long as its deadline allows.
Its recorded answer (`through_cursor`) is the whole answer over the ids up to that key, so a client that walks several pages can guard each of them.
It is offered for one named place: a page over several places, or one that ends inside a row's timeline, has none.
It can be empty, so an empty page with a cursor means go on, and only an answer without a cursor is the last one.
`PrimaryRows.include_system_from` (`typed.primary-rows-system-from`) appends `_system_from` (`Timestamp(Microsecond, "UTC")`, nullable and null for staged rows) after `_origin_database` in the answered Arrow IPC stream and carries no recorded answer witness.
Each owner seeks its own bounded window under the read's one pinned cut, with its own page allowance, so the work is the range's owners times one window.

`QueryWork.AccessPath.PRIMARY_KEY_SEEK` reports admitted row slices examined in the window.
Ordinary `Rows` uses its compatible declared projection or the bounded primary storage window.
Hosted and embedded reads use the same typed-page plan to select an operator under the admitted definitions and visibility.
Both engines use `ReadResult::record_pages` to capture a query or its fused components under the answering cut and scope.
Embedded `read` and `read_bounded` retain observations by default.
Embedded `read_with_options` takes an `AnswerWitness`: `Inline` omits them, matching hosted `record_answers = false` without changing the page or its continuation, and `Unasked` also seals no witness, matching hosted `unwitnessed`.
For single-place id order in either direction it uses the same storage-key cursor as `PrimaryRows`.
The seek includes the boundary key only when the cursor can continue within that row's valid slices.
Valid starts within a storage key are ascending in either direction.
The primary evaluator, covering planner and Store adapter use `read::primary_order` for that decision.
For a complete single-place range, `seek::range_access` lets a caller accept a different physical order and restore logical order after draining every page.
The same place bounds and point rules decide whether primary access restricts the range.
An ordered choice reports the suffix order, the actual index admitted by `ordered_page` and whether the window enforces every filter term.
This is a static plan, distinct from the execution evidence in `QueryWork`.
A caller requiring restricted access can refuse `RangeAccess::Scan` before reading.
`PrimaryColumnarPlan` borrows the admitted definition, predicate, cursor and projection together.
ValidCoverage tracks maximal half-open runs by start for newest-first history, predecessor images, assertion repair and projected row hydration.
An edit probes its predecessor and visits only overlapping or adjacent runs, including when a hidden version leaves no image.
With E edits, peak K runs and G emitted gaps, ordered coverage work is O(E log(K + 2) + G) and retains K runs plus the current gap output.
Every visited interior run is removed by the ensuing cover and each edit inserts at most one run.
A final unseen edit can still bridge the last gap or leave it vacant.
Signed derivation still visits each held version, binary searches its ordered slices and may shift an entire suffix on splice.
Folded expiry tests the predecessor end once per intersected version when required, even across multiple folded targets.
Charge every derived entry, payload byte and surviving edge separately.
The direct path resolves coverage before discarding hidden or expired winners, orders surviving slices with `primary_cmp`, and evaluates the residual over `Projection::input_columns`.
`PrimaryWalk` consumes the actual disjoint ranges and checks each visited key against its range and predecessor.
`KeySeek::settled_prefix` takes only nominees strictly ahead of the first unread page bound and the nearest live key.
Both reader branches consume the page suffix after nomination, so prefetch cannot advance coverage.
A bounded nomination with a missing put identity refuses before the walk can drain.
`Read.Visibility.Primary.continuing_partition` splits a successful page from resolved overflow and outstanding matches.
`reopen_suffix` uses strict storage order to exclude exactly the emitted prefix at the same cut.
A later cut must resolve its own winners after the boundary.
A persisted seek derives `RangeSeek.exhausted` from processed pages, pending nominees and peeked live runs, including at the exact allowance.
The memory source instead observes the end of its ordered map iterator.
A later unopened range or unread work makes an empty filtered result inconclusive.
A nonempty unresolved result retains only its last emitted position, while full drainage permits a terminal negative observation.
No row page authenticates a missing whole key: the captured file inventory, live runs, physical bounds and winner resolution must be faithful at the cut.
The traversal retains a range ordinal, a count and one key, with a final peek across the live runs and no extra page fetch.
`Query::check_row_page` binds incoming and outgoing positions to the answering definition independently of the payload representation.
`PrimaryColumnarPlan::prefix` takes the last emitted ordinal and first extra match from one residual mask.
`PrimaryProgress::parts` releases only collected evidence for exhausted or known-successor windows.
A page with disabled recording can have the same continuation without carrying an empty substitute record.
`Keyset::precedes_position` compares at the authored bound's precision, while `is_page_position` requires all returned ties for the definition and scope.
Only the selected prefix is projected, with unrequested fields null in the full Arrow schema.
A sparse null keeps its row and origin while a vacancy contributes no row.
At an unresolved frontier, binary partition of the admitted staged map keeps equality in either direction.
Admission still visits all edits, but merging builds keys for only logarithmically many probes and the retained additions.
Staged queries use the typed path, where an edited key suppresses its committed timeline even if no staged row passes visibility.
The common observation concerns admitted rows and their continuation at one cut, with physical decoding budgets and availability still local to each path.
The same retained cut gives repeatable pages, and a sweep at head can reflect intervening writes.
The retired single-place logical id cursor returns `InvalidPredicate`.
Across places an id order that differs from storage order requires a complete bounded window; a larger sweep can use `PrimaryRows`.
An order without a compatible plan receives a typed refusal.
When the bounded primary window cannot establish the next match, either row spelling can resume from the last admitted result.
The page distinguishes exhausted input, a known matching successor and unresolved progress.
An unresolved empty prefix receives a typed refusal and a page with unresolved continuation has no answer witness.
A unit cursor uses `UnitRows`.
Such a page seeks the unit's entries at each selected place by itself, so its work says nothing of a place that the query leaves out.
A count, an aggregate and the recorded answer of a unit still walk all entries of the unit and drop the other places after it.
The row page records the erasure subjects of its admitted inputs for answer custody.
Capturing the witness uses these dependencies without opening the whole primary range again.
Counts and aggregates retain their separate row reduction route.
`rtdb-value::id::TableIids` binds table identities from the snapshot to lineage keying supplied by `rtdb-keys`.
`rtdb-value::id::RowIids` applies the captured table's placement class to derive row identities through that same keying port.
Index-time resolution reads through `CatalogSnapshot::overlaid`, which resolves tables only within its one database by construction, so no transaction-scope check remains.
An overlaid capture uses its private transaction time for SQL temporal bounds while retaining the admitted durable cut for catalog lookup.
An explicit system-time cap still restricts the rows and signed entries visible through the overlay.
Only `ReadStage::Catalog` keeps a cap to replay when statement residency replaces the unloaded snapshot.
After opening, `Basis::system_limit` intersects the temporal cut with the resident cap for both ordinary scans and text statistics.
At a fixed temporal cut and fixed admission head, two successful cap histories with the same installed minimum give the same future windows under further narrowing.
A private time of 20 over durable time 10 admits a private row at 20 until a cap of 10 excludes it.
Erases through the observed head still apply and an untimed control prefix stays untimed.
`ScanAdmission::require_table` checks the entire immutable partition slice before any label, share or predicate filter can remove a member.
A stored scan with no partition or a failed temporal conversion refuses before evaluation.
An admitted genesis partition can answer with zero rows because it has a temporal basis even without a recorded time.
A passing pin is necessarily Whole, so no lease can supply a second system limit or lapse during corpus collection.
One check per partition costs linear time and constant extra space.
`RTDB.System.Execution.SessionBasis` connects this reduction to event admission, historical partition selection, committed slots and the compacted erase endpoint.
Delivery still requires the live ledger and the held head's mask observation even when the row cap or selected position is older.
The C ABI uses the session's statement preparation and `StatementAdmission` columnar execution ports and pulls batches through `ResultCursor`.
It prepares and reads against the default database captured when it created the statement.
A statement's `QueryContext` takes the host's execution ports (entropy, monotonic and wall clocks, scan indexes, side indexes) as one `QueryHost` value when it is built (`QueryContext::hosted`; `QueryContext::new` is the detached host), and no builder sets one afterwards.
A statement's context also takes one `Observation` when it is built (execution observer, tracer and span parent, application name, CPU budget): every statement a node serves, wire reads included, is observed through the node's configured observer and tracer, and `Observation::unobserved` stands only where none is configured.
The context takes its clock, time zone, system-time cap, snapshot token, reader scope and delivery guard from the admitted basis and the bound statement settings.
Read settings and detached query constructors require an explicit reader or decision scope.
The session takes the reader scope from the authorized attachment and verifies a held read's database identifier before opening its catalog.
Every execution context holds its plaintext delivery scope from construction.
SQL preparation, cached-plan rebinding and result-field emission consume a borrowed `QueryBinding` containing the catalog, time zone, dialect option, memory allowance, cancellation and preparation tracing.
The [SQL parity matrix](sql-parity.md) records the current grammar, binding and window execution observations to qualify before changing their owners.
Direct session SQL queries hold the selected catalog and its capture pins in `QueryAdmission` during binding.
Protocol preparation and schema-only requests borrow the admitted catalog through `StatementPreparation` and leave a bare `BEGIN` pending.
Direct and prepared protocol SQL resolve statement settings against the bound plan and arguments, then open the execution context once.
Row, Arrow and fast parameter-projection execution keep the admission's original catalog pins and observation.
The session records the transaction's claim read from that same capture before the cursor executes.
Any read strictly inside `(cap, marker)` of an in-place restore is refused with `Undone{marker, cap}`.
Every successful tracked read returns a sealed `QueryClaim` whose footprint is fixed by the bound query and cut regardless of the rows returned (empty windows included).
Stateless `QueryContinuation` tokens reopen the exact same basis, statement instant, query digest, and parameter digest across pages.

## Query boundary and side-index narrowing

`RTDB.Read` defines `Snapshot`, `visible`, and `names` and imports no `RTDB.Query` item; `RTDB.Query` (owned by Pass I in `proof/RTDB/Query/`) imports `RTDB.Read` to evaluate bound plans, CTEs, aggregates, `ORDER BY`, `LEFT JOIN`, `RANK_ADMITTED_COUNT`, and `ENTITY_SORT_KEY`.
`PreparedQuery::open_bound` selects claims using the execution's immutable `SideIndexes`, which pairs one provider and reader per kind.
`collect_index_declarations` groups by database and table and keeps only first-partition declarations equal in full on every other captured partition at its own index basis.
Equal names and generations can describe different columns or analyzer bytes in two databases.
`select_claim` discards proposals outside their provider kind or captured declaration before comparing costs.
Missing agreement or a disabled reader leaves the scoped primary path available.
`ScanCursor::open` checks the partition identity again and propagates a failed read.
For `CandidatesNarrowResolution`, ordered narrow scans and document fallback share `Candidates::from_entries`.
An absent ordered bound scans the whole place prefix, while repeated postings consume one key grant.
`RTDB.Query.SearchVisibility.posting_fold` separates physical posting fidelity from the scalar implication and derives coverage after projection.
This requires complete relevant signed sections, faithful encoding and successful required loads.
A stale nomination can select a key whose current winner fails the residual.
Only the resolved, visible occurrences passing the full predicate reach the result.
The adapter reads typed tables: at most 64 queries answered at one cut (none reads the cut alone), each over the rows its seeks at its places read, resolved against the table's definition there.
A query naming no place and no family selects every place and seeks its table whole as one key range.
Every-place reads and change-feed selections require the current writer epoch or unrestricted Read over the database.
Sealed reads and feeds authorize every-place selections using unrestricted Read.
A query whose filter's top-level conjunction requires `_units` to contain a unit seeks that unit's `units` index entries, at every place at once, and reads by key the rows they name at its places (`rtdb_typed::seek::predicate_seeks`).
A table may declare one column under a system name, the nullable `Binary` column `_span`, and a filter that requires a value of it seeks the same index under the digest of the span (`rtdb_typed::seek::Posting`).
A `Filter::Cleared` is the outer filter of a predicate that names no place: it holds the label of a reader, places that it leaves out, and a residual that requires a unit or a span.
It selects the rows at every place whose label flows to the reader's (`rtdb_value::place::Clearance`), and an entry at any other place is dropped by its key before its row is read.
Its pages (`Shape::UnitRows`) follow the order of the row keys, and a page resumes only after a row that it returned, so no key of a hidden place leaves the reader.
The budget is charged for the entries of the hidden places too, so a read can run out of it because of rows that it does not name.
`RTDB.Read.ClearedPlaces` proves that the answer and its guards ignore the hidden places.
For a declared ordered index, the planner chooses the longest leading equality or membership prefix, then intersects comparisons on the next column into a half-open derived-key range for each prefix and each selected place.
The reader seeks those section ranges and applies the full predicate to the resolved rows at the same cut.
An unrestricted scalar fallback compares the static seek with whole alternatives fitting one additional `MAX_ORDERED_PREFIXES` range allowance across distinct places.
A static seek wider than that allowance runs directly.
A scalar whole-table scan in the batch supersedes competing scalar seeks for the same table.
Otherwise each positive seek costs one unit per range start plus one per live entry from signed summaries at this cut.
Equal costs prefer fewer entries then static preference.
For example, 40 entries in one range beat two entries spread across 42 requested ranges.
This heuristic can increase row fetches.
The static seek opens under ordinary read admission, as a plan without alternatives would.
Each alternative opens under a speculative allowance (`rtdb_typed::optimizer::Speculation`) of `SPECULATIVE_RANGES` range slots and `SPECULATIVE_BYTES` cumulative bytes, capped on the read's admission before allocation.
A losing candidate, the replaced incumbent and a refused alternative release their range buffers and held sections before the winner executes, while their IO stays spent.
A refusal by the cap or by the read's own admission ends costing and keeps the incumbent, so speculation never refuses a read the static seek answers or changes its answer.
Peak admission while costing is still the incumbent plus one alternative.
Hosted section repair reserves from the read's scoped memory budget directly rather than through charged bytes, so there the cap covers range buffers only, a refused repair still ends costing, and discarded bytes undercount.
An unknown first estimate keeps static selection and an unknown challenger cannot win.
Only the winning unrestricted comparison supplies an operator `Choice`: an exact estimate or the reason it is withheld, why it won, candidates costed and uncosted, and bytes discarded.
The estimate precedes staging, residuals and deduplication.
It can stop at zero or discard a losing subtotal after merging all signs of a range.
An empty committed window still leaves staged additions to evaluate.
Section opens consume ordinary read admission, and one enclosing window can include unrelated prefixes.
Text, exact vector and spatial searches open only the ranges that they sought, all in one opening.
Scoped scalar reads keep the static choice.
Ordered pages choose without row statistics and can refine a compatible order with extra singleton pins.
For example, given `(rank)` before `(part, rank)`, ordering by rank and id with `part = 'p'` uses the second index, while two alternative parts retain the first to avoid extra runs.
The same choice serves the covering and ordinary ordered readers at every cursor position.
For unrestricted row pages with a compatible order, the reader streams the unpinned suffix and id from the ranges at the explicit places and family members.
The section merge filters version slices for the valid selector and expiration at the captured cut before resolving candidates.
An ascending order uses the implicit ascending id tie break.
A descending order specifies the id as descending, so the reader can reverse the complete suffix.
The keyset bounds each range before scanning, and the reader merges the ordered ranges and resolves points in batches for the limit and one lookahead.
The valid-time row cursor includes the place and valid start after the order values and id.
Its range retains the tied row at that place so its subsequent valid slices remain eligible.
The read counts logical candidates independent of the number of files.
`typed/src/ordered_merge.rs` owns that merge for the general reader, index-only rows and late materialization.
`ordered_merge/page.rs` clips each planned range at a position, after it for a continuation and through it for a footprint.
A page followed by its continuation gives the rows of one unbounded read at the cut, once each.
The encodings of indexed values and ids are prefix-free and sort as the values do, so an entry's suffix is its row's position.
A continuation inside one row resumes at the slice with the next valid start.
Late materialization refuses a candidate that names two instances.
Its candidate holds every entry at one suffix and place, so a row limit or work bound never falls inside a tie, and the slices of a row ascend by valid start.
A range whose next key precedes the one it just gave is refused as a corrupt section.
The sorts of ranges and instance ids beside it order fetches only.
At the ordinary page work bound, `ordered_answer` has drained all equal suffix and place entries of the last candidate.
`page::stops_short` makes this stop decision for all three row readers.
One pending merge head establishes that work remains, without allocating its group or finding a passing row.
The fragment retains the full planned ranges and continues after the last examined candidate.
An empty merge is terminal here.
A strictly funded subject read stops at its allowance whether or not candidates remain (`page::stops_at_allowance`), so its last page can be empty.
Replay reaches the bound with the pending candidate in hand, so it stops where serving did.
An ordinary count or byte overflow instead clips the ranges through the excluded match and resumes after the last delivered row.
A sparse fragment can contain no matches.
The continuation routes back to the exact retained cut and binds the query, section generation, restore incarnation, erasure admission and effective read scope.
A covering ordered index can supply counts, groups, integer sums and extrema from its sections.
For a label-scoped reader, the range prefix fixes the stored visibility column to admitted labels, after any leading fields fixed by the predicate.
The plan uses row resolution when a label cannot be fixed within the prefix bound or the index may contain a virtual backfill for that label.
A count whose predicate is fully expressed by its key ranges adds their signed block summaries at the cut.
For example, on `(status, amount)`, a nested conjunction fixing `status = open` and bounding `amount >= 150` selects one range per explicit place.
When the caller records the count, the erasure set still includes the admitted versions below 150 and those with other statuses.
On a complete unit-free section without fork ancestry, staged edits, overlays or legal holds, the durable reader can enumerate that set from signed entries if every row at each selected place is admitted.
This costs a scan of the selected places even for a zero count.
Otherwise recording can read base rows, and contributor redemption independently recovers the requested columns and occurrence evidence.
A row request with an empty projection and limit one still owes identity, origin, units and a possible continuation.
A row page's `Projection::Columns` names the declared columns its answer carries; system columns (id, place, units, valid time, expiry) always come back, and `Projection::check` refuses a column the table does not declare.
The reader resolves each candidate row whole at the cut, judges the predicate, visibility, mask and order on that whole row, and only then applies the projection (`Projection::apply`), so a projection never changes which rows an answer holds, its keyset or its continuation.
It narrows what the answer carries, charges to the read's budget and transfers; a projection that keeps every index and filter column skips the copy.
Answer admission reads the filter, place-set residual, resume keyset and order columns from every returned row, so a client sends a projection that carries them: Bijection's one fetch projection rule (`Query::narrow_rows`, and the kernel's `fetch_projection` for a pick) adds them, and its embedded and remote Stores refuse an uncovered row page before sending it.
A joined partner spec (`JoinedPartnerSpec.project`) and the ranked shapes (`Query::ranked_projection`) widen their own transport projection by the columns they read in the same way.
Because the projection applies after resolution, it places no requirement on the source that resolved the row.
Only the separate predicate existence probe can stop at its first live match.
On recorded ordered pages, late materialization fetches rejected candidates too when needed for erasure evidence.
A work-limited continuation resumes the merge after its authenticated suffix and place, including when its last page contained no matches.
Other covered aggregates seek the shortest prefixes fixing their residual predicate, group and measure fields.
The reader folds each prefix once, weighted by the number of admitted valid slices at the cut.
At the work bound a group or count answer carries the fragment and a continuation at the first unread prefix.
The aggregate is exact once all fragments are merged by group key.
Counts add, extrema combine over their non-null values, and integer sums stay signed 128-bit until the final conversion.
Every group sum folds one `rtdb_value::exact_sum::LinearSum` (exact integer part, exact floating part, net non-null contributor count) in rows, section batches and fragments, and converts to the answer type once per group.
A sum is null exactly when its net contributor count is zero.
Floating group keys and extrema use the typed value order, with signed zeroes distinct and NaNs last.
A list, vector, point, record or geometry is a group by its bytes: `[0.0]` and `[-0.0]` are two groups, and so are `[5]` and `[5.0]`, because only a number that is the whole value is brought to one form.
A write can store any NaN in the group of a total, and the total keeps its bits. Only a query that names a NaN as its group is refused, because rows that hold a NaN can lie in several groups.
Typed human-readable records encode floating identities by the unsigned binary64 order key as 16 lowercase hexadecimal digits and reject keys outside the image of the declared width.
Binary samples retain their payload bits, while bound scopes normalize NaNs recursively before binary serialization.
Floating comparisons run against decoded prefix values to account for the difference between typed NaN order and the physical key order.
A query containing a floating sum uses admitted row resolution and the configured read memory budget.
A floating sum is the exact sum rounded once, so row order cannot change it, but a section fragment carries no exact floating state, so it keeps the row path.
The passive instant-series reader merges staged reductions with a lower-bound seek on place and id.
The embedded source lends entries from its timeline and the durable source indexes signed instants by creation-ordered block slots.
Each inline append validates canonical columns and the prior incarnation’s mask before publishing any slot.
Restore rebuilds the index, rewind truncates its chains and erasure rebuilds them after slot renumbering.
The index occupies one entry per retained incarnation plus one chain per distinct start.
It adds no checkpoint field.
Admission also retains a per-block reservation derived from declared column expansion, decoded buffers and sample sizes including unit collections.
The reader reserves the high-water mark before decoding, including candidates that later fail visibility.
This account covers application buffers and excludes allocator and codec-internal overhead.

At and Present probe backward and strictly forward as requested, skipping masked, expired, erased and inaccessible candidates.
An unrecorded range page seeks inclusively to revalidate its anchor and stops at one visible lookahead.
The cursor relies on immutable cut contents and binds the system clock as well as position, query, overlay, incarnation, scope and erasures.
Recording and replay commit the complete selection to retain origin and unit evidence even beyond the returned page.
A `Filter::live_at(t)` predicate, the only filter this shape takes, judges sample expiry at the later of `t` and the clock, for the capture at the cut and for the replay at the commit.
Without it a sample that expires between a quiet database's last commit and the attempt refuses every retry, since each reads the same cut.
For All and Overlaps, each resolved memory timeline and the latest inline view own a persistent signed radix index.
The latter covers retained cuts from the maximum creation or remaining mask delta onward, since compacted base masks apply throughout retained history.
Rewind across that boundary rebuilds from retained blocks.
Each inline extent also shares one immutable signed start per physical slot across manifest clones.
After recording a nonempty delta, repair consults only its submitted bits, including any redundant ones, and removes only matching chain tails before another block load can suspend or refuse.
For B blocks, S distinct starts and M submitted bits this costs one identity lookup in O(log(B + 1)) per addressed block and M chain searches in O(log(S + 1)) each, plus at most 64 branch levels per winning removal and their summary work.
Duplicate-only deltas skip repair.
This excludes bitmap subtraction against earlier deltas, block discovery and decoding, manifest copies and projection.
The ordered transaction already holds disjoint displacement intervals and removes them directly, advancing the cover boundary from accepted masks.
Checkpoint admission and erasure rewrites derive fresh roots from validated inline samples.
Ordered edits remove the reduced intervals before inserting surviving replacements.
Recording and replay walk the gaps between reduced masks and merge visible surviving puts at origin zero.
A covered subtree can be reused only when its common radix prefix stays clear of neighbouring masks inside the selection.
For example, inserting 3 after starts 0 and 2 must pair 2 with 3 before joining 0.
The recipe retains units from all staged puts even when outside the window, superseded or withheld.
Only unmasked visible committed runs add committed custody.
The earliest and latest deadlines replace the minimum and the separate relative-lifetime flag.
A nonpositive relative lifetime ends at the least signed timestamp, and an unbounded leaf makes its ancestors unbounded above.
A passed finite maximum prunes the subtree before inspecting attachments, even across mixed labels or units.
The extra deadline costs constant space per node and is recomputed only on rebuilt paths.
On an exact index, mixed governed sample labels or a failed lifetime bound reopen the branch down to decisive children.
A denied common label or a closed common attachment excludes the run, while one expired leaf cannot suppress its sibling.
The ordered walk merges custody directly into the private selection and discards it on admission failure or cancellation.
A digest already held from an admitted staged put or visible run is open under this same immutable mask.
No decision survives into another selection.
An uncovered cut still requires a full resolved scan through the same ordered commitment.
The cursor restricts delivery alone, so every selected address contributes even after lookahead.
Replay uses complete covered roots without decoding delivery rows and still consults the intervening event history.
Only recorded observations can authorize replay.
Scratch holds one decoded block and one candidate alongside the staged reduction, page, distinct recorded units and at most two recorded boundary instants per answering series.
Individual seeks cost a tree descent plus a binary search in the creation chain and a check of the applicable mask deltas.
A large block still needs a full column decode, interleaved starts can alternate blocks, and hidden runs, retracted starts, future-only chains and vacant prefixes can exhaust the addressed range.
A homogeneous fully covered address requires one policy check per common unit and one custody merge per unit, plus delivery of at most the anchor, limit and one visible lookahead across covered addresses.
For E staged edits, ordered reduction takes O(E log(E + 1)) map operations including removals, plus key comparisons, cloning, admission and unit hashing.
One pass walks at most E masks and descends at most 64 levels per gap boundary, plus the policy and attachment splits inside gaps.
For R terminal runs in those gaps, binary splitting visits at most 2R nodes away from boundary paths.
A single exceptional label or expiry in an otherwise uniform address reopens at most one path of depth 64 and its siblings.
The walk seeks once into staged survivors and streams them in order, hashing visible staged bytes with at most 65 pending radix pieces.
For U unit occurrences offered to custody and D distinct digests, union costs O(U log(D + 2)) comparisons and retains D digests.
Across accepted committed runs at most D new closure lookups succeed, with no second set.
Rejected runs may repeat all their attachment lookups and alternating policies or units can expose every index leaf.
Staged validation, delivery and cold scans check their own candidates, including hidden rows before the next visible result.
Index storage includes linear nodes, labels and attachment digests, with shared unchanged subtrees.
Admission commits to the SHA-256 digest of each value and replacements copy paths.
A checkpoint stores the digest and length with the slot, so a rewind can rebuild evidence without fetching values.
An uncovered scan resolves every candidate in the affected window and hashes visible commitments.
Delivery fetches the value of a visible result or reduction input only after charging the request for it.
Sum the expanded extents over actual block opens including repeats for decode charges, while scratch uses their maximum.
Two uncovered histories can agree through lookahead and every subsequent slot except the final visible leaf, where a different origin changes the recorded commitment.
Neither address enumeration nor history validation is bounded by the page limit.

A native `Shape::InstantSeries` page orders the timestamps within each address by `SeriesDirection`.
An exclusive `after` cursor continues toward earlier timestamps in descending order.
The cursor binds direction and the half-open `ValidSelect::Overlaps` range, and both directions commit the same ordered evidence.
For a reduction, name one place and id, use ascending order, no cursor, a zero row limit and the range from `series_query::Reduction::support`.
The read feeds visible starts directly to the operator, including the nearest visible predecessor when reading frames.
Store numeric fields with `series_query::encode_fields` (RTN1) or frames with `encode_frame` (RTF1).
The query refuses malformed values and does not infer a numeric encoding from opaque bytes.

For a canonical row image, select `Input::RowFields` (wire `ROW_FIELDS = 3`) or `Input::RowFrames(RowFrame { samples, spacing, span_micros })` (wire `ROW_FRAMES = 4`, with `row_frame`).
The envelope is one record with sorted fields `address` (record), `body` (record), `custody` (bytes), `offsets` (record of Int64 acceptance offsets) and optional `seal` (bytes).
All lengths and member counts are big-endian u32.
A leaf has a tag byte, payload length and payload.
Lists (0x0c) and records (0x0d) insert the count before the payload length.
List bodies concatenate cells, and record bodies concatenate length-prefixed UTF-8 names in strictly increasing byte order, each followed by one cell.
Only direct field names in `body` are measure inputs.
The reader checks envelope and projected cell framing, skips unselected payloads by length and binds the entire original image to replay.
Custody and seal remain opaque and the caller must authorize clear fields before requesting a reduction.
A selected bytes cell (0x0a), including ciphertext, or a name in acceptance offsets refuses the query.

Tagged scalar inputs are null (0x02, empty), Int64 (0x04, signed big-endian), binary64 (0x05, big-endian IEEE bits) and decimal (0x06, signed big-endian i128 coefficient followed by one scale byte in lowest terms).
Untagged protocol numbers (0x10 signed, 0x11 unsigned, 0x12 finite binary64, all eight bytes big-endian) read as binary64.
A missing scalar or null contributes no number.
A frame names a body field holding the count (1 through 8192) and uses `RowSpacing::Step(micros)` or `RowSpacing::Offsets(field)`.
The offsets field is a body list of whole microsecond offsets starting at zero and increasing strictly.
The last offset cannot exceed `span_micros`.
Every measured array contains exactly the count of binary64 or untagged numbers or nulls.
A null or NaN is absent.
The frame layout is required only for row frames.
`Answer::Groups` keys contain a single timestamp.
Bucket measures follow request order and reading cells are the value, basis (missing 0, observed 1, previous 2, next 3, linear 4), and nullable before and after timestamps.

A caller that has already resolved one series can read it at chosen instants with `rtdb_typed::series_resample`, which performs no read of its own.
Each reading names its basis and the samples it used, the nearest sample always decides, and an instant with no sample within the declared gap is missing rather than zero or null.
The operator declares the exact sample range that can decide its instants, holds two samples, and gives the same readings for any split of the instants read with their own ranges.
`rtdb_typed::series_buckets` folds such a series in windows, and its exact sums are canonical text (`ExactSum::text`) that a caller stores and adds, so a rollup of rollups equals one fold of the samples.
`rtdb_typed::series_frames` turns stored frames into the samples both operators take, holding one frame charged to the caller's account until the next one tells where it ends.
A `Query.total` names an `IndexDef.total` and supplies its group tuple in declaration order.
The query predicate supplies the selected places and valid window.
The reader folds that group's signed contributions from the sections at the cut, with no row lookups.
A label-scoped total can use those summaries directly when the group includes the stored scope label.
The requested label admits the entire range or makes the group empty.
If the group lacks the stored label, the reader admits each named version under the same visibility rule as a row read.
`Answer.total` returns the count and exact signed 128-bit sums in the declared measure order.
The page returns each queried table's definition at the cut.
A text, vector or fused page contains at most 128 hits and a spatial page at most 4,096.
The passive `RankedText` owns the consumed prefix separately from the positions ordered by geometric selection.
`ScoredText::rank` compares the cursor with the same descending score, ascending ID and place key as the window.
`RankedText::next_chunk` orders the first chunk before comparing its first candidate with the current count lookahead or byte cutoff.
Selection at the first unissued index leaves a minimum pivot there, so subsequent calls can compare the next sorted position or pivot before extending the ordered prefix.
`TextBounds::proves_order` tests every outsider against the last issued candidate, independently of outsider order.
Changing the admitted corpus requires fresh scoring and selection unless the recorded stability or epoch evidence covers the change.
`RankedWindow::page_boundary` borrows the first excluded full position for both count and image overflow.
A replacement must improve that position, and popping the maximum can only tighten it further.
Full positions must improve this boundary, while `beyond_page` compares only the prefix known before hydration.
Only a strict loss excludes the unordered remainder, since equal keys may still differ at a hydrated slice or origin.
A failed point read discards this local traversal before `RankedText::footprint` can certify a page.
The certificate uses all scoring inputs, including outsiders, and the issued prefix even when residuals return nothing.
This relies on complete signed sections at the pin, correct selection partitioning and point reads that resolve the nominated identity.
An untimed text page first fetches at most the page size plus one candidate per ordered chunk, then filters the rest against the resulting window.
Holes can require a second fetch, and the entire chunk still contributes to the stability prefix.
Temporal candidates keep a single batch so slices sharing a key share the point read.
A vector cell bounds distance alone, so a tied ID can still win.
`VectorRanking::excludes_omitted` applies the same closed ceiling as row admission to the minimum unopened bound.
`RouterModel::probe` sorts each place by lower bound and path.
`VectorRanking::trim_cells` splits each place before the global sort, preserving every tie and reducing excluded suffixes to their least bound.
Count calibration obligations before the split, since a required excluded cell prevents a recall stop inside the retained prefix.
If probing stops earlier for recall, its first unopened bound replaces the larger excluded minimum.
The resumed window independently counts strict hits or refuses.
For C cells and K retained, the global sort uses O(K log(K+1)) comparisons and O(K) slots alongside the largest local probe.
Local model traversal and sorting still visit all C cells, and exact flat scoring still accounts for every admitted distance.
An empty cell supplies no strict hits and the page boundary alone cannot discharge the remaining calibration budget.
Typed vector scoring reuses the query norm across rows without changing component order or normalizing the dot product inputs.
Text, vector and fused pages carry the query's whole-place footprint even when empty, and a spatial page the [ranges that can still change it](spatial.md#typed-spatial-seeks).
A strict loss of the next region prefix also bounds the rest of an already fetched batch, before timeline lookup or residual evaluation.
The batch read and point correspondence checks still precede that decision.
A spatial region page that spends its candidate bound ends early with a continuation after the last position it inspected.
Internally a text page also carries its derived-key footprint in the exact section generations that served its selected places.
For epoch-scored text, the ranker scores admitted postings using the published corpus held by the pinned section source.
Its footprint includes the posting ranges and the vector of permitted label epochs at each selected logical place.
An unreadable label neither contributes to the sum nor advances any dependency of a restricted read.
An admitted label with no corpus at a ready place contributes zero and its first epoch invalidates the footprint.
Text and fused replies report `ReadFootprint.text_statistics_partition_limit` when their ranking uses exact admitted statistics after exceeding 64 partitions.
`ReadFootprint.text_scores_may_be_sampled` says that published statistics may score the page.
It follows from the table's definition, the reader's scope and the request alone, so it does not tell a reader of expired, erased or hidden rows.
For reads requiring their own exact corpus, the ranker centers the text stability box from that admitted corpus and certifies the candidate order through lookahead.
The typed matcher selects the footprint's generations and places from an ordered commit before passing admitted entries to the shared matcher.
Derived witness payloads use the database's AES-SIV read-token envelope with a distinct purpose.
The encrypted payload binds the captured cut and restore incarnation, the section identities and ranges, the valid selector and a digest of effective read authority.
The seal has no elapsed-time deadline.
The judge admits the exact cut against the catalog's retained floor and the ordered history floor raise.
A hold that keeps a cut readable beyond the usual history window also keeps its witness redeemable.
The encoded plaintext limit is 16 KiB.
The sealer first tries a lossless variable-width encoding when the exact evidence does not fit its usual encoding.
An oversized witness retries with neighboring candidate ranges merged within their place until a cover fits or no pairs remain.
The sealer then tries whole candidate places before returning the unsealed place scope.
Coarsening preserves section generations, place boundaries, exact text statistics and the sealed authority.
An index-served answer carries either `ReadFootprint.derived` or `ReadFootprint.place_wide`.
In a read with `ReadRequest.unwitnessed` (`typed.unwitnessed-read`) each footprint says `ReadFootprint.unwitnessed` instead, because `place_wide` invites the client to guard the whole place.
Such a read serves a caller that presents nothing of it, as an old cut is read: no query is refused because its witness cannot be made, neither the summary over places whose dependency is too large nor the fused search with a membership selector.
It carries the frame and the Exact seal of its cut only if `require_cut_evidence` is set, because they prove the position and not the answers.
Every check of erasure, labels, epochs and the history window is the same as in another read.
A typed mutation submits the opaque bytes through `Guard.witnessed`.
Those bytes, and those of `Answer.recorded_answer`, are an encoded `GuardToken` (`rtdb_index::guard_token`): a format version and a sealed premise.
Every issuer seals one and every opener refuses another version, so a caller holds no index section, summary or place range that it could read.
The writer opens the seal and checks its scope, restore incarnation and retained cut at the ordered predecessor.
It seeks the changed keys at the selected places, reconstructs the signed commits from the retained versions with the apply deriver, and uses the shared matcher to decide the guard.
The guard admits each sign under the visibility of the version it names, including a retraction caused by a hidden replacement.
An admitted write at a new family member invalidates the witness of the previous place enumeration.
Every host judges a new family member by `touch::touches` before the shared matcher sees the commit.
A selection of every place is judged in the same way, as a new place can join it (`Predicate::grows`).

An approximate vector read is guarded by what it could have read and not by what it touched.
Its answer is a function of three things: the vectors at its places, the active routers, and their calibrations.
Its footprint is the whole flat range of each place, and the judge derives every vector write into that range again, also where a router serves the place.
`router_sections` adds the routers: `first_router_change` sees an activation or a retirement, and `first_calibration` sees a new calibration.
So the claim that a guard needs, that each write which can change the answer lies in the footprint, can be stated without a word on which cells the read opened.
It is wide on purpose, because a far vector is a candidate too.
An exact read consults no router and watches none.

A spatial read is exact, so its claim is the one of an ordered page: a row that the footprint does not hold ranks after the lookahead or lies outside the area.
A short page keeps every leaf that it sought, and a full one keeps the leaves as near as its lookahead (`SpatialProbe::settle`).
The claim rests on the cover: each point or shape within a distance posts to a leaf of the cover of that distance.
Since cell recipe v3 a stored shape is covered by the rule that covers the query, so this holds for shapes as it does for points.
That a cell is told to miss only where nothing of the shape is in it rests on rounding bounds that are not proved.

The shared matcher judges only the signed questions: point and successor candidates, membership deltas, exact sums with their contributor digest, and text statistics.
Definition, erase, restore, row-history and family-member changes are the caller's channels: the first commit one of them fires on ends the fold at that version without being matched.
`Filter::matches_columns` evaluates row terms over borrowed declared values, including private fields held separately by an adapter.
Absent fields read as null. Keyset comparison reads through the first unequal value, including the ascending ID tie-break when needed.
The caller still resolves place membership, provides the logical units and applies the valid window.
An indexed place-set filter selects one named family through an ordered membership index on another typed table.
A `PlaceSetUnion` carries a nonempty list of exact destinations and indexed selectors under one outer filter with an optional residual.
An exact destination carries the logical place bytes, including an empty place, and contributes the data dependency of that place.
Each indexed selector accepts a complete indexed tuple, a tuple prefix or an ordered range with inclusive lower and exclusive upper tuple bounds.
An indexed union selector can also share its registry and valid window across a nonempty set of ordered half-open intervals.
Each interval names its family, and a grant can span families without granting access to destinations in the gaps.
Intervals must be sorted and disjoint, and the typed codec refuses an empty, reversed, overlapping or unsorted set.
Unbounded range ends use the edge of the registry place.
The host updates its membership rows in the same commit as the authority change.
The operand declares an ordered Binary or Id column whose value names the destination in the family.
Null, empty, oversized and out-of-family destinations admit no member.
Distinct admitted destinations across all selectors form the place set before data matching, ranking, aggregation or pagination.
The reader opens the membership section at the data cut and applies the same reader scope independently to the membership table.
Before opening the registry posting section, the reader records its admitted dependency at the pinned cut.
A refusal carries the examined registry observation and its joined `custody_edep`, including when the section open itself refuses.
For a bitemporal membership table, the reader selects the explicit valid instant or window, defaulting to the admitted cut's instant.
The membership table can express validity with its valid timeline and requires a definition without row expiry.
An index-served answer binds each selector's membership section, generation, ordered interval, destination column and fixed valid window alongside its data dependency.
The live matcher and `Guard.witnessed` invalidate on a membership change inside any selected interval, family and window.
The selector retains its dependency when another selector admits the same member or the data range is empty.
Hosted and embedded guard replay resolve rows once per registry table and place within the same cut, scope, owner and erase mask.
RegistryReplay identifies repeated table and place pairs from the predicate or retained ranges before reading any rows, with O(I log(I + 1)) comparisons for I intervals.
At a place used once it streams each eligible key through MembershipRange::member without retaining a key index.
At repeated places it projects rows once per section, arity, member column and fixed window and partitions ordered keys by destination family.
Taking a key removes it only from this transient union, so overlapping selectors still hold separate witnesses.
For P projections and I intervals, charge I ordered projection lookups, the actual histories resolved, and the sum over projections of R row visits, encoding bytes and O((R + I_p) log(R + 2)) ordered comparisons for R candidates and I_p intervals there.
Each nonempty selector uses one bounded extraction iterator without cloning a selected key to seek it again.
Every matching key pays for at most one removal per projection, plus tree rebalancing, destination insertion and byte comparisons.
Scratch holds all resolved places and their projected key and member bytes until the union finishes.
Distinct windows can still require P complete passes and a cold scan can differ only at its final grant.
The original recording walk still observes each selector separately for custody, budget, refusal order and digest.
On an indexed place-set read, writes at other family members stay outside the data footprint until a membership change.
Each registry selector is resolved at the line time of that frame.
The adapter advertises the union as `typed.place-set-union` and advertises `typed.place-set-exact-destination` and `typed.place-set-interval-set` for the additional selector arms.
A committed answer can seal its membership dependency for a live interest.
Rows, counts and groups without a signed data plan capture a row-history dependency over the exact admitted destination set.
The registry dependencies retain their ordered intervals and fixed valid windows.
This route is advertised as `typed.place-set-row-witness`.
The feed tracks the applied activity examined for witnesses independently of its row cursor, including when a row page stops inside a commit.
The minimum stable premise in the feed's existing deadline index also wakes the applied wait when the ordered cut crosses it, even on a disjoint write.
The candidate prefix ends at the later of ordered time and the keeper lower bound, or ordered time alone when the keeper is unavailable.
The separate node wake only requests another judgment.
A new premise requests a keeper round immediately, since the node clock can trail Store time.
A page that consults no keeper preserves the translated wake for an unchanged premise.
Silence at a due wake retries after one node second even on a trailing clock.
The signed translation clamps only after adding the remaining keeper interval to the node sample.
A regressed witness head wakes the applied wait and cannot certify a normal page, even when the row cursor is behind both positions.
Restore and expired-cursor replies still take their own paths on supported histories.
A placed schema wakes the single-owner witness wait and forces every witness through the single-owner refusal, since the retired split history cannot identify all moved owners.
After a missed notification the wait reopens the applied head against retained addresses, series edits, control boundaries and the family baseline.
An uncertain window forces judgment and a failed read grants no quiet coverage.
The stream needs continued polling, completed page reads, command traffic that yields to the page branch and, beyond ordered time, an advancing keeper floor.
No wall-clock delivery bound follows.
`DerivedFootprint::visit_watch_places` projects partition and corpus epoch addresses directly, including nonmatching text inputs.
Registry addresses come from membership records without testing every data range against every selector.
The same deduplicated table and place map feeds applied wake and page selection.
No hit list certifies a miss or a residual exclusion.
Empty ordered ranges retain table coverage, and a spatial cutoff narrows activity only to the places carried by its captured ranges.
A time-only cause carries the judged position, which may equal the subscriber basis.
Bijection's interest hub withdraws coverage and resets such a subscriber before the next observation.
Router activations and calibrations retain their origin until candidate selection.
The table definition posting records whether each owner depends on routing, so an exact vector watch can share its place with a routed watch without inheriting its calibration dependency.
A range correction still needs both signs under the original scope because an outside candidate can enter or a formerly visible candidate can disappear.
A registry-only commit can wake a positioned interest without a matching row event.
An expiry matches the same keys and statistics as a signed withdrawal.
Scope unsupported by the single-owner judge uses the place-wide dependency, including staged pages, whole-table selections and text interval reads of valid-time tables.
`Answer.recorded_answer` seals a fixed-width content address under the database's answer-handle purpose.
The held record carries the scope and cut, signed candidate ranges, clocks, admitted unit digests and opaque version identities, the answer digest and a digest of the recipe.
The read captures those identities at its pinned cut from the selected data places and registry ranges under their own R18 and R52 visibility.
Guards, failed-guard conflict sealing and Changes registration check the same dependency premise against the current mask.
The client echoes `Answer.answer_recipe` in `Guard.answer_recipe` with the handle.
The recipe carries the residual, shape, cursor and staged operands under its own token purpose.
Place selectors and registry intervals are represented once in held evidence.
Ordered redemption authenticates the handle and recipe and checks the held cut before accepting the guard.
For an exhausted ordered run, `ordered_answer` retains every bound from `OrderedPage::ranges`.
An empty read of [10, 12) and one of [11, 12) therefore disagree on an insertion at 10.
A row-limit page clips each range at the first extra match, including its IID tie position (`OrderedPage::footprint`).
The Verus area `ordered_selection` proves that a stored row outside that footprint comes after the page.
`RecordedAnswer::capture` preserves these ranges and binds the projection and cursor through the recipe.
The memory predecessor's `answer_conflict` and the single-log adapter's `answer_changed` can replay after a signed change or expiry.
A removed transient match can leave the answer equal even though the signed witness changed.

`RTDB.Query.TypedRange.indexed_path_iff` relates this logical guard to `Recovery.OrderedIndex.scanRows` for one ascending integer run at a point with the key, IID and a projected value.
It derives the frontier from the original indexed answer and compares both directions of the visible image changes at each cut.
Physical signed entries may cause additional replay.
Correspondence of those entries, expiry inputs, projected data and authority to the cuts, token authentication and digest equality remain implementation obligations.
Work-limited section cursors, byte caps, multiple places and SQL session claims are outside this result.
On a shared ordered key domain, `valid_extension_protects_capture` derives the narrower page protection from `Writer.SessionClaim.disjoint_extension_iff`.
This compares the two validators' coverage without assuming a typed read emits a SQL claim.

A reader, including a follower, refuses a retired placed manifest as `InvalidReadWitness`.
A missing held body, a retired cut or an intersecting erase is refused as `InvalidReadWitness`.
The single-log floor and restore retire expired records.
The passive witness batch holds one slot per distinct checked ordinary or fused address.
A retry reuses a marker tag only within one generation.
After rotation a clean capture at the same cut and digest must first replace the old marker conditionally.
This also covers a stale preflight whose marker landed after the last page.
A reserved slot spends its conditional tag before the send.
Only a successful replacement or exact fresh readback marks the slot held.
Confirmation requires every slot held and rechecks the shared generation and minimum cut.
An interrupted purge may leave a body or an authorized delayed send until a successor completes the sweep.
Redemption checks the bytes again across two fence observations and still requires current mask and recipe checks.
A sweep uses the issuer's key constructor on fresh bytes and the listed position.
Only the exact canonical address can survive a negative selector result.
A conflicting embedded position aborts the pass before settlement.
The R53 family purge retires single-log holds whose unit digests or version identities intersect that erase before recording settlement.
Live subscription summary inputs may contain grouped values and are kept on the live witness path.
The adapter advertises the handle as `typed.held-answer`.
The node's shared read memory funds typed row seeks, section views, definitions and change pages, for both live and sealed reads.
Held row and change results retain their admission while the response is projected.
Preparation evidence reports the configured memory bound.
Compatible ordered pages merge the section runs of every selected place.
For a reference comparison use a single explicit place, a constant indexed field selected by equality, and ascending order on that field against `Shape::PrimaryRows`.
The ID and valid-start ties then give the same order, although the physical cursors and dependency ranges differ.
An empty order on `Shape::Rows` can itself select a covering plan.
`OrderedPage::has_single_id_run` uses the chosen window after intersecting all memberships and removing nulls and duplicates.
For example, intersecting {1, 2} with {2, 3} fixes the indexed field to 2 before ID traversal.
After decoding the entry or matching the hydrated key, `OrderedPage::matches_candidate` applies the residual and exclusive cursor for index-only, late materialization, ordinary ordered reads and replay.
A covered filter discharges only its indexed constraints.
The selected place, valid window, visibility and erasure remain mandatory.
The row cursor uses the existing keyset value list and appends the place as a binary tiebreaker for selections that may span places.
The ordered witness clips each run through the visible lookahead in that same order.
Covered aggregates seek equality and comparison bounds before evaluating covered residuals.
Counts whose filter is fully represented by equality or membership prefixes take the signed summaries of those prefixes.
Named totals return signed 128-bit unscaled sums in declared measure order.
Read each Decimal sum with the scale of its named column in the table definition at the answer's cut.
Text and spatial readers return `Answer.Rows.ranked_resume` when another hit follows, and vector readers return `Answer.Nearest.resume` with their served mode, exactness, distance bound and examined count.
Spatial reads open repaired sections for the selected prefixes and use the canonical cover meeting to nominate each row version.
Both spatial orders use `spatial_rows` to hydrate distinct keys from the captured source and group their admitted pieces by key and version.
Each nonempty candidate batch keeps only its intersection with the preceding batch and fetches the missing points in key order.
For batch key sets Kᵢ with K₀ empty, the number of point requests is the sum of |Kᵢ ∖ Kᵢ₋₁|.
The working set holds at most 128 keys, including resolved absences, and the still unconsumed pieces of those timelines.
A point with H pieces costs one source resolution and O(H log(H+1)) grouping comparisons per consecutive run, plus a logarithmic version removal per nomination.
A long single-key run therefore groups once, while an alternating eviction pattern can still cost a whole timeline per batch.
Charge cold blocks and source scratch on each miss, and account separately for posting traversal, residuals, row bytes, admission charges and the ranked window.
An interrupted page, continuation or rewind starts cold.
A recorded answer collects the versions and units of every row at its places through `SectionSource::row_units`, which holds no column of them.
The memory source and durable `seek_rank_rows` apply visibility and expiry to resolved winners, including empty histories.
A missing group or wrong row key refuses the batch.
A partial retraction can leave two pieces of the same version with equal score and different continuation positions.
The distance budget counts that version once and the region budget counts its leaf, ID and place once.
Temporal spatial pages remain excluded from recorded-answer replay by `RecordedAnswer::capture`.
Their cursor binds the section generation, effective scope and erasure admission.
The scan enforces a logical candidate bound and uses the ordinary configured read memory budget.
A ranked cursor pins the request to its retained cut before replica routing and seeks strictly after the last hit's rank position under the same query and staged overlay.
The heap and exact resume use the same comparator for each operator.
Text dictionary expansion skips staged keys before choosing the first surviving posting for each token.
The opening envelope covers possible terms, while the final frequency ranges follow the expanded scorer order.
A visible document rejected only by the row filter can change BM25 through length and frequency.
A version rejected by row clearance contributes to neither the restricted exact corpus nor its hits.
Signed replay checks that every selected place has an answering owner before opening postings, including an empty range.
It groups contributions from split owners by request position, keeping an empty history distinct from an unanswered point.
Ordered and ranked hydration check group count and row identity before flattening, including restricted corpus admission and mixed text statistics.
Vector flat and routed candidates consume the nominated version and valid slice within their own row key before exact cosine scoring.
An exact flat search exhausts every surviving place stream, including candidates behind the previous heap boundary.
Sorted inspected hits alone give no exact top-k guarantee for omitted cells.
An omitted lower bound strictly above the closed ceiling excludes every unseen hit.
Otherwise `VectorRanking::finish_calibrated_bounded` requires the requested number of hits strictly below that bound in the resumed window and reports approximate service.
A first-page certificate alone cannot authorize a continuation, and a tie at the bound cannot count toward recall.
Text orders by descending BM25 score and vector by ascending cosine distance, with ties broken by ascending ID, place, valid start, originating version and ordinal.
Spatial distance reads order by ascending geodesic distance in metres on the WGS84 ellipsoid, with ties broken by ascending ID, place, originating version, ordinal and valid start.
A spatial region scores every hit zero and orders by ascending leaf cell before the same ties, so each page reads the index from its continuation and stops past its lookahead.
A committed hit's row coordinate consists of its originating version and within-commit ordinal, so writes at the same system time have distinct continuation positions.
The cursor requires an explicit version field, including zero for staged hits and logical replay positions.
Under a single ordering authority, an aggregate section page over explicit places can record its signed fragment and logical continuation.
The dependency covers the input through the next prefix, including retracted prefixes that can consume page work.
The historical domain comes from the held log and catalog before any answers arrive.
For a distributed read it would have to tile the requested cells exactly once at the common predecessor, with the corresponding region, owner and epoch on each response and a common admitted mask.
A lone assertion is indistinguishable from the prefix of a cancelling pair until the other region answers.
Even an empty run can carry a mask.
The retired interpreter supplies no such domain.
`require_read_owner` checks both admitted schemas and the physical catalog for movement and checks the resolved database, applied upper bound, version floor and restore exclusions.
Typed issuance, existence, indexed interest, registry capture and signed replay require this evidence before a hidden or empty selection can succeed.
The selector still supplies the recorded time and the caller retains its delivery grant obligations.
A whole SQL capture admits logical place grouping but no synthetic shard, even under a live lease.
For each disjoint total window, `OwnerSectionSource` supplies the signed runs under the held mask or fails.
`section_snapshot` compares the resident view with the catalog's flushed tables before repair, so an absent required leaf cannot certify an empty run.
The comparison checks one table per section request and retains no second inventory.
Replay also compares the held catalog by identity before reusing a comparison across rounds.
The same logical row cut can outlive a physical catalog replacement.
A refused or interrupted opening yields no successful comparison, page or subscription and grants no retry authority.
After a possible change, the writer uses the serving prefix walk on the predecessor's signed sections at the assigned expiry clock.
Single-log text observations over explicit places reuse the serving BM25 scorer, with signed predecessor postings and the corpus statistics admitted at the assigned clock.
For a table without valid-time slices, replay compares the new page from the recorded logical score, id and place.
The single-log signed replay also serves approximate vector and fused observations over explicit places on those tables.
It loads the predecessor's router lifecycle, models and calibration when the query uses learned routing.
It compares the vector serving evidence and each nullable component rank along with the page.
Fuse takes 2 to 32 bounded text or vector windows at one cut, with each component's table, predicate, staged overlay and read authority.
With Data capability `typed.fuse-source-projection`, each component supplies an explicit live projection checked against its own table.
All legs on one schema-qualified table contribute to its output column union, including legs with distinct places or filters.
An all-columns leg widens that table alone.
Captured and replayed fusion borrow each component window, including its full admitted payload and origin.
The merge compares overlapping images by value before discarding zero-weight contributions or applying table-wide vector ceilings.
A candidate borrows its table, place, ID and complete image and holds one charged vector of rank slots.
The ranked heap charges and copies only a competitive hit's table projection and any selected nulls.
It can record a byte cutoff without copying an oversized payload.
Staged additions share immutable rows across component query expansion and the ranking digest streams their contents in the same canonical order.
The typed evaluator shares one complete answer definition per table across an expanded batch and its fused outputs.
A backfill in that definition still costs space even when a narrow hit omits it.
Component ranking, full-image equality, schema metadata and observation recording still depend on the complete inputs.
A narrow fused page does not bound those costs.
A named nullable column with no stored cell returns an explicit null, while an unselected column has no cell.
Fused and staged Arrow streams encode explicit nulls as present typed values and use Arrow validity for presence.
RTDB adds each weight divided by 60 plus its one-based rank, and reports how each vector component served.
The cursor binds the component selections, projection identities and ranks, and resumes strictly after the last hit's descending score and ascending `(table, place, id, valid_from)` position.
A shared selection can carry one scored observation, and independent selections carry their component observations.
Text cursors bind the section generation and candidate ranking after erasure and reader admission, so a change to that ranking requires a fresh read.
Data Read and the typed evaluator use the same cut check for ranked cursors.
Adapters use `RankedPageOrder::admits_page` to validate projected hits and strict progression in the native cursor order.
The prior and next ranking seals bind different positions, so equality of those seals cannot establish continuity.
The engine recomputes the binding on redemption.
A region's projection omits leaf cells, leaving leaf membership and order with the engine.
Even when no candidate survives projection, its continuation must advance past the prior position.
A typed or SQL read that goes on from an earlier page hears `RankedContinuationStale` for each event that ends the page (`page_told`), and the log names the event.
A ranked cursor naming a different exact cut of the same database returns `RankedContinuationStale` with definite non-application, including when the mismatch is detected before routing.
Typed vector reads select candidates from signed entries at the pinned cut and resolve candidate rows by point.
The requested vector mode defaults to approximate at the declared recall target, and a small filtered population is scored exactly.
A label-scoped approximate request on a non-bitemporal table can record its exact flat vector answer for ordering.
After the signed dependency signals a possible change, the guard compares the projected rows and scores, logical continuation, recall, distance bound and examined count under the same row authority.
A row whose `_expires` has passed at the cut (`Row::live_at`, the one expiry rule the writer's judge also applies at its commit time), and a version an erase masked, reads as absent.
SQL applies the same rule in `rtdb_query_scan::RowVisibility`, which every stored row a statement reads passes, at the last instant of the scan's system window: the cut, `t` for `FOR SYSTEM_TIME AS OF t`, and the cut again for all system time.
A statement of an open transaction judges both at the transaction's own time, because its database may have last committed long before.
A scan of all system time therefore omits every version whose `_expires` has passed at the cut, and an archive export with it.
A read at an earlier cut still shows a row that has expired since, before and after the sweep deletes it, until the history floor passes that delete: a rewrite of files drops the version for the floor and never for its lifetime.
A SQL or XTQL scan reads no version that ended at or below the history floor, for `FOR ALL SYSTEM_TIME` and every other system selector (`Snapshot::readable_system_time`).
Its answer is therefore a function of the cut and the floor, and does not change when a rewrite drops such a version from the files.
A read across shards starts each shard's rows at that shard's own floor.
The version in force at the floor is read whole, with the system time it really began at.
A system selector that names only instants below the floor is refused `rtdb/history-window` with the earliest readable time, as a cut there is, because an empty answer would say that no row existed.
Only the target of a SQL `ERASE` includes expired rows and versions still stored below the floor (`Scan::includes_expired`).
A `rtdb.v1` change page closes a row that expired before the batch, without an image of it.
The typed change feed (`rtdb.data.v1.Changes`) is one bidirectional stream per client process and database, served where the database's writer applies and holding the database awake while open.
After reassembly, [`ObservationWindow`](../../rust/crates/typed/src/replication.rs) admits a whole page against its database and requested window.
A quiet advance carries coverage. Only a disclosed retirement strictly ahead of the cursor speaks for a collected prefix.
A restore must cover the cursor or meet it at its cap, even when the marker is beyond the requested ceiling.
For a consumer with an independent source commitment, `Frontier::plan` takes the writer, birth, head and floor from one held observation.
The backend authenticates the retained predecessor there. Intersecting its disclosed dependencies with current closures takes precedence over both idle and budget replies.
The passive `rtdb_typed::changes::whole::WholeWindow` merges admitted per-interest walks for consumers that acknowledge only complete commits.
It clips at the shortest covered prefix, limits the union by group count and retained native bytes, and keeps quiet coverage after a full page unless a later covered group was omitted.
Projected equality and receipt identity govern overlap coalescing.
The memory database drives that fold with `merged_changes` under one opening and one work allowance.
It admits even a witness page beyond the requested ceiling before clipping, drains partial commits, and withholds a restore until every selection has passed retention and erasure.
The database binds each native page to its retained writer stamp.
The caller projects rows and checks its own envelope before publishing the resulting prefix.
The ledger preserves each erase's issuer and source version.
The feed reads its own history prefix directly and emits other ledger erases at the receiving version that first reflected them.
A page reads each row that it names from the newest version down to those that stood before its first commit (`Reader::page_histories`), so its cost does not grow with the history behind it.
Below a delete it goes on to the newest put, which names the row.
It judges the versions after its last commit by their headers alone, so a feed that lies far behind an often-written row still visits the pages in between.
A page over a range that the owner signed no addresses for finds its rows by the headers of the files in reach of its window.
Range repairs and surviving images use the declarations and row versions of that receiving cut.
An expired Changes cursor reports the first version that satisfies both the position and time floors.
The floor of a feed that ends always lies after the refused cursor (`rtdb_typed::changes::floor_after`), so a follower that takes a new read there does not meet the same end again.
The time floor refuses a cursor only if it passed a version that a page from the cursor can show (`floor_drops_a_version`), so a follower at the newest version of a quiet database never expires by time.
History projects the time floor onto the surviving line, so a floor in an undone interval advances to the authenticated restore marker.
The time floor includes the first version at its timestamp, and a positional floor can retire a prefix of that tie.
A positioned range erase rebuilds its images using the erasing version and its visibility declaration.
Scoped SQL Changes selects image visibility from each batch's own version.
Native `rtdb.v1.Changes` finishes collecting the page before it opens its response stream.
It consumes the source query context at that boundary, releasing the captured catalog and storage context.
The schema, restore marker, row frames and trailer each obtain a fresh delivery grant from the materialized page's egress state and check the current attachment before handoff.
That state carries the original read cutoff, plaintext dependencies and delivery authority through the connection's write fence.
Lazy SQL execution keeps its source capture while it can still fetch data.
Typed row origins use the recorded write position when the row has no written-basis stamp.
`_origin` exposes the originating commit version on that database's version line, with `_origin_database` identifying an ancestor when applicable.
`rtdb.data.v1.ChangeWriterReceipt.commit.position` exposes the version of the change event, including when its images have been erased.
An `Interest.latest_rows` registration follows one place family of a table without valid time on a positioned Changes feed.
The existing event, byte and group bounds first select the covered cursor interval.
The coalescer retains the last visible and unmasked point change for each interest, place and row id in that interval.
It drops before-images and keeps schema, range and address-only erasure events in their admitted order.
The coalescer holds one address per distinct point and does not change the resumable cursor, including partial commits.
Embedded `MemoryDatabase::latest_rows` applies the same page projection after the embedded authority and mask.
Admission checks the Write right for a cursor pin before opening the writer route, and the decoded cursor, limits and seal requirement drive the feed and its reply checks.
Its Active Object (`rtdb_adapter_server::verbs::change_feed`) holds a persistent interest index (`rtdb_adapter_server::protocol::interests::InterestIndex`).
Authority entries and interests share the feed's 64 MiB residency limit.
The client registers and unregisters interest IDs individually and refreshes credentials by authority handle.
With `typed.byte-budgeted-selectors`, a Changes selection registration and the open of a sealed range use the shared 4 MiB Read envelope.
A wide Changes registration that exceeds this byte budget is refused at its interest id and the stream continues.
An exact-destination `PlaceSetUnion` in `Selection.filter` selects its distinct literal places with the union's residual in both a live feed and a sealed range of Changes.
With `typed.place-set-indexed-interest`, live Changes also accepts `PlaceSet` and indexed `PlaceSetUnion` in `Selection.filter`.
Registration resolves the registry at the feed cursor's complete basis in the interest's own scope, including the predecessor when the cursor is inside a commit.
The feed charges the captured destinations and registry dependencies, and positioned pages deliver row events there with the residual and the original image projection.
Data changes can deliver events while the interest stays live.
The existing witnessed feed drains through the complete commit that invalidates a registry dependency.
A page reads the interested tables under their definitions at the applied head, limited to explicit place ranges unless an interest follows the whole table or a place family.
Each event names its interest's ID and retains its writer receipt.
The stream's credentials admit opening under Read and cursor-pin controls under Write.
A feed registers each credential with `RegisterAuthority` before using its handle in `RegisterInterest`.
The port admits the capability chain against the stream's SPKI-bound client key and binds any writer epoch to the database.
An empty chain uses the stream's credentials only when those credentials are configured credentials.
The authority entry holds its read call, label scope and lapse time, while each interest holds its handle.
A page reads each table once per distinct scope and gives each interest only the touches its scope reads.
On a positioned page an erased image that passes the interest's place and visibility checks is `RowEvent.erased_address`.
It carries the original writer receipt and table without a place, row identifier or image.
For a single owner, it signs only the table and receipt at the event's commit.
Only a whole-table interest whose scope can read the original table's visibility may see the slot once the row history is gone.
Positioned Changes reads a bounded receipt prefix from each historical owner's retained address register.
When an original cell owner has retired and the placement proves its history was carried, the cell's current owner supplies its row touches at their original positions.
This includes addresses and touches adopted after the upper bound of a page.
The minimum incomplete receipt bounds the merged candidate window before projection, including the erase and repair events in the last commit.
The adapter applies the encoded byte and delivery count limits after expanding receipts to interests.
Each pair of original writer receipt and interest consumes one delivery slot, including when its before and put images span several fragments.
The encoded byte budget includes all fragments and shared table images for the selected prefix, and equality admits the prefix.
An internal partial scan with no authorized delivery resumes on the server.
The public intra-commit continuation comes from the last delivered writer receipt and interest.
Filtering those addresses to an owner preserves each receipt even when the owner receives only some events from the commit.
The port checks each active authority once before a page and once after its snapshot.
A failed check or expiry ends the handle and all its interests before further delivery.
`RenewAuthority` refreshes a live handle under the same admitted scope and target admission constraints, preserving its interests and the feed cursor.
`UnregisterAuthority` releases an unused handle.
### Changes feed cost contract

Credential admission and renewal run once per authority handle.
Each active handle is checked once before reading a page and once after its snapshot.
A failed check or an expired credential ends the handle's interests and releases their charges.

An attached feed at a complete cursor waits for applied writer addresses in a watched table and explicit place.
A place-family selector uses a table-wide wake because its storage keys span several ranges.
The first read after registration and a partially consumed commit still require a page.
Restore, erasure and retention boundaries, certificate progress and bound lane controls can also demand a read.
The feed uses a conservative wake when the writer's retained addresses cannot establish the affected range.

Within each place bucket, puts probe row IDs, equality prefixes and ordered keyset intervals using both before and after images.
Other filters stay in the residual bucket, and address-only changes can reach the entire place bucket.
The full selection, validity and visibility checks still govern each candidate.
A row selection names full images, keys only, or a set of declared columns for its table.
The same set applies to every readable before slice and put.
The hosted scan keeps the union of predicate and delivery fields for one table and reader scope, including the full image when required.
Visibility, erase masking and historical slicing still use the original history.
The retained predecessor copy charges selected payloads before allocation.
The embedded path borrows retained images for matching and charges only the delivered row shapes to the page.
Each matching interest strips private fields independently after testing both sides of the edit.
A projected put with a predecessor known to be masked under that scope refuses `IncompleteHistory`, including after embedded purge.
The projection preserves the envelope even with zero declared fields.
Every selected nullable null has an explicit entry, every omitted name is absent, and a missing non-nullable value refuses delivery.
Each table and exact projection has one Arrow stream, shared across eligible interests and commit groups.
Those streams contain only images referenced by events in the delivered prefix.
In positioned Data Changes, one delivery includes every fragment of an original receipt projected to one interest.
A first delivery can exceed the requested page byte target and still settle alone.
Packing verifies the reply size with exact seal evidence and protobuf framing and can shorten the prepared prefix without reopening row images.
If the delivery cannot fit even alone, the definite page-byte refusal names its original receipt and interest.
Native readers use the same first-delivery rule with retained image costs and a hard limit of 64 MiB.

[Complete-commit assembly](../../rust/crates/typed/src/changes/assembly.rs) runs after raw page admission.
The decoder validates order and the exact opening event. The assembler joins a continuation only at the same stamped commit.
A returned prefix can leave a private cursor and a charged tail. Neither the cursor nor the tail advances public coverage.
An embedded turn drains each partial source at or below its bound, takes the minimum completed cut including quiet sources,
then orders projected events by writer and truncates only between groups. A quiet suffix survives when every group fits.

An unfinished assembly or one multi-source turn has 128 MiB of logical charge and 65,536 work items.
Each read costs a step, even for an empty page. The decoder charges events and repeated references before projection.
The assembler enforces an inline event minimum. Callers must also charge variable-size payloads, including expansion
of shared images, and keep the same allowance through each source walk. The charge bounds admitted data and steps,
not allocator overhead, temporary codec storage or CPU time. A refusal leaves the last public cut unchanged.
A client whose commit cannot fit this budget needs a positioned consumer or a narrower selection.
For keyed lanes, the in-memory engine owns both directions of the writer receipt conversion.
An event cursor must match a receipt in this database before the next page is projected.

Witness work follows the indexed tables and places of signed posting ranges, routing inputs, summary contributors and memberships.
For T touches, `Witnesses::candidates` traverses each touched table’s whole posting at most once for place touches and skips places after a definition touch.
Quiet fanout costs the touch lookups, fresh and due enumeration and ordered insertion of the visited posting entries, retaining at most two sets of T tables and the distinct selected IDs.
Uncertain coverage selects every live witness.
An indexed min-heap also selects clock-due witnesses when no rows changed.
Router transitions select the affected table and place and the evaluator seeks the lifecycle records for that table.
An uncertain activity window calls for the ordinary witness judgment at the held cut.
Each witness keeps its own judgment and any pending invalidation drains through the required row cursor.

### A feed whose opener holds nothing

An opener that keeps no row, sample or answer from an earlier read or page says so with `ChangesOpen.holds_nothing`.
The server then fixes the head that is applied at the opening, and no erase at or below it ends the feed.
Each page is read at that head or a later one, so it shows nothing that such an erase took.
An erase above that head ends the feed as before, and a cursor below the retained floor still expires.
A reader that opens again with rows of an earlier feed leaves the field out.
The embedded engine has the same feed as `changes_holding_nothing`, where the caller keeps the opening head.

### Cursor pins and witnessed changes

A single-owner feed can enroll its starting cursor with `ChangesOpen.cursor_pin_id`.
Its optional `cursor_account` uses the same principal and quota namespace as a named feed pin.
A reconnect cannot transfer its live slot to another account.
`CursorPinned` reports the acknowledged cursor and fixed keeper deadline before the feed reads any interests.
`AcknowledgeCursor` moves the retained commit only through delivered coverage and receives `CursorAcknowledged` after the writer's decision.
If another stream has already acknowledged a later commit in the same live enrollment, an eligible acknowledgement still receives `CursorAcknowledged` and the durable pin keeps its later commit and original deadline.
Retries of those acknowledgements still settle after the floor rises past the earlier cut.
`CursorPinLapsing` reports the last acknowledged cursor and fixed deadline even if an idle feed is waiting for new work.
The feed paces the warning from the authoritative keeper interval using a monotonic timer.
The same principal can reopen the enrollment at its acknowledged commit before expiry.
`Interest.target.witnessed` redeems the same `ReadFootprint.derived` used by typed guards under the interest's own effective read scope.
The witness cut must be retained at registration and for each evaluation.
A handle renewal preserves the effective scope bound by its witnesses.
`Interest.held_answer` accepts `Answer.recorded_answer` from a committed indexed PlaceSet read under `typed.held-answer-interest`.
`Interest.held_answer_with_recipe` accepts a committed answer's handle and matching `Answer.answer_recipe` under `typed.held-answer-interest-recipe`.
Registration authenticates the recipe against the held answer and opens the retained dependency directly under the feed memory budget.
The recorded body validates the original handle against both its bytes and recorded position before registration, count redemption, or ordered guard evaluation can use it.
The adapter authenticates and redeems the handle under the interest's scope and the current erase certificate, and charges the decoded dependency to the feed's memory.
The embedded engine registers inline positioned witnesses and held answers through its memory ports.
Both engines open the same held dependency, project the same captured rows, and defer invalidation until the positioned cursor drains those rows through the observation.
Embedded answer custody records unit digests from the admitted data destinations and registry ranges at the observed cut.
Embedded redemption and purge intersect those digests with closed units, so a closure outside the dependency leaves the hold redeemable.
The interest follows the captured ranges and may conservatively invalidate when a candidate changes.
The membership witness advances independently of the row cursor, including while a row event page is partially consumed.
A positioned feed additionally delivers data-table events at the captured destinations and valid window under the interest's own R18 scope and the R52 mask.
For a recipe-backed interest the authenticated residual also selects the row images.
An observed invalidation ends its positioned interest after delivery through that observation, including the rest of a partial commit.
The capability is `typed.positioned-witness-events`.
The unsharded evaluator starts from the witness cut, so registration includes changes that preceded the feed cursor.
It evaluates admitted signed commits with the shared matcher in live mode and arms the feed for the next relevant row expiry.
`Answer.summary_footprint` seals complete section-served counts, groups and totals under the same dependency envelope.
The live matcher combines all admitted signs in each commit before comparing its answer.
A complete signed count witnesses the count and a fixed 32-byte digest of its admitted occurrences.
Each occurrence binds its place, immutable originating version and effective slice when present.
The originating write binds the occurrence's release provenance and erasure unit attachments, so changing those attachments or replacing the release changes the counted occurrence.
The digest combines signed block summaries under the same retained cut, scope, ranges, valid window and erasure mask as the count.
An equal count invalidates the live witness when its contributor digest changes.
The capability `typed.count-contributor-witness` advertises `ReadFootprint.count_contributor_digest` alongside the authenticating derived witness.
The capability `typed.complete-count-witness` accepts `Query.complete_count` for one complete committed Count under the admitted cut and its section budget.
The complete form combines all admitted prefixes in the same signed fold, including selections that require multiple ordinary Count fragments.
It starts at the beginning of the selection and can return one held answer and one signed dependency for the merged result.
The capability `typed.count-contributor-cursor` accepts `Query.count_contributors` with that held answer and its recipe at the exact cut.
It also accepts a recorded ordinary Count or Count fragment with the original predicate, overlay and input section cursor.
Hosted and embedded authenticate custody and use the same contributor projection over their admitted typed row source.
The original Count and its signed section boundaries must replay before the Store exposes a page.
The held observation names the immutable row versions, and the projection returns each qualifying contributor's place, label, unit references, and the declared fields requested for authority and release checks.
A committed contributor also carries an occurrence identity and effective valid slice for strict reuse.
Staged contributors carry the same projected metadata with no committed occurrence identity.
The Store caps a page at 128 occurrences and 1 MiB of frames, where a frame is the canonical bytes of one contributor (`rtdb_typed::count_contributors`, `row.rs`).
One traversal measures a borrowed row and encodes its built contributor, so `Page.charge` is the exact sum of the frame lengths, and a page that differs from it does not leave.
The wire carries those frames unchanged in `CountContributorPage.frames`, and the receiver checks both caps before it decodes one.
Protobuf and gRPC framing and the `next` position come on top of the cap.
A page uses the original cut and primary order: place length, place bytes and id, which is storage-key order, then valid start.
A page resumes strictly after `CountContributors.after`, the `ContributorPosition` the previous page returned as `next`: the last delivered row's storage key, its valid start and the number delivered through it.
`rtdb_typed::count_contributors::page` walks the selected places (`RecordedAnswer::selected_places`) from that key through `SectionSource::primary_rows` in windows of 129 live keys (`PrimaryWalk`).
It stops once the window's settled key and the staged overlay through it hold 129 admitted rows, or when the selection ends.
Every candidate at or before the settled key is then known, so the page delivers the first 128 in order within 1 MiB and names the last as `next`.
A page that names `next` must have delivered fewer than the count, and the page that names none must bring the delivered number to exactly the count, so skipping or repeating a row refuses `InvalidReadWitness` before the Count is usable.
For S selected rows between the cursor and the 129th admitted row, a page reads S plus at most one window of rows and holds at most 129 admitted rows plus one window.
A complete redemption over R rows in the selected places therefore reads about R + P·129 rows for P pages, where the earlier offset form replayed all R rows on every page, about P·R.
Each page still replays the original Count over its signed sections, and a unit selection, whose rows can lie at any place, still replays all its rows on every page.
The capability was renamed with the cursor: protobuf peers ignore unknown fields, so a client of the offset form would otherwise read a first page as the whole count.
A client must consume the entire projection before releasing its Count through an authority or custody gate.
The projection is reconstructed from retained, scoped, erasure-masked reads, while stored custody keeps only the held observation's dependencies.
An invalidated custody token or retired cut uses the existing InvalidReadWitness refusal.
R77 occupancy describes retained puts, which can include superseded versions, so it cannot enumerate a live count's contributors.
Totals compare the returned count and sums under the declared overflow policy, and grouped summaries fold signed multiplicities of covered inputs through the query's aggregate evaluator.
The grouped read folds its charged ordered tuple map in bounded batches and consumes the exact section count before recording the result.
A live matcher shares the immutable ordered root and stages changes by copying touched paths.
The first tuple of each affected run fixes its group representative and can exclude strictly worse changed extrema when all edits sort later.
A requested count must balance and an edited non-null sum input or an uncertain tie requires the ordinary run fold.
All paths still validate the signed contributor digest and checked multiplicities before installing the new root.
For D distinct changed tuples and G touched groups among N tuples, replay takes O(D log(D+N+1) + G log(N+1) + A) ordered operations plus decoding, comparisons, copied node bytes and measure work.
A counts old and new tuples in uncertified runs and can span the whole selection.
One hot group can therefore cost both full runs even for one changed winner.
The live root retains N tuple counts including losing contributors, with transient space for changed tuples, copied paths, affected groups and their fallback aggregates.
Opening a serialized recipe still decodes the complete bounded seed, and a fresh judgment still needs the covered history and clock boundaries since capture.
Both reuse the complete Count's contributor digest for the live admitted occurrences.
`ReadFootprint.aggregate_contributor_digest` carries the 32-byte digest alongside the authenticated Groups or Total witness under `typed.aggregate-contributor-witness`.
Keeps may contribute arithmetic residue without an originating occurrence.
The signed fold seeds clock transitions with originating versions and effective slices, so an opposite sign cancels the same contributor.
An equal aggregate with different admitted contributors invalidates the live witness, while the recorded-answer guard still compares the value.
When expiry removal transfers an event into a kept count, the live total judges the admitted count and its signed retractions in the same commit.
For a fixed valid window, the live evaluator starts with the admitted expirations at the sealed cut and updates those boundaries as signed commits replace their contributions.
A moving total also seeds admissions and removals from the selected version slices and kept counts at the sealed cut.
It projects the valid boundaries through the frame's clock offset and cancels future transitions when signed writes retract their contributions.
Every boundary at an instant joins the writes at that instant before the comparison.
The feed keeps the interest registered when a clock boundary leaves the value and contributor digest equal.
The summary arithmetic uses its exact captured ranges, while partial aggregate pages keep their page frontier dependency.
`Query.complete_groups` under `typed.complete-group-witness` requires an admitted covering ordered projection and a committed selection.
It folds all covered prefixes in one budgeted read and returns one `Answer.groups` with value evidence for the entire result.
`Query.live_min` under `typed.live-min-witness` names an ordered index and the column following its pinned prefix.
The signed section read takes the first admitted non-null value of each prefix and composes their minima at the pinned cut.
Its single ungrouped measure is null when the selection has no non-null value.
The witness checks the minimum and the occurrences tied at it after combining each complete commit or expiry instant.
Held minima recover erasure dependencies through the exact winning index prefixes and point reads of those rows.
Changes in larger values leave the witness live while its read authority and historical premises hold.
`typed.empty-range-witness` tests `[lower, upper)` in the leading binary column of a declared ordered index at one explicit place.
It uses the read's inclusive cut and an exclusive lower version, with complete row authority and retained, continuously defined signed sections.
The section fold counts at the first included version and nets each later commit before looking for a positive count.
A positive result names the first occupied version, even if a later commit deleted the matching rows.
An empty result issues a derived seal that binds both interval bounds and the exact index range.
The witness has no row projection in Changes, and a later occurrence in its range invalidates it.
Valid-time and expiry tables, interrupted definition or restore history, and an erasure mask that could hide historical occupancy require different evidence and are refused.
`Query.first_expiry` under `typed.first-expiry` answers the first instant in `(after, through]` at which a row stored at the read's cut expires.
It counts a row that has expired and is not swept yet, because no commit records that change.
It seeks each selected place's `expires` entries in instant order and reads the rows they name, because a renewed row keeps its earlier entry until a sweep.
One read seeks at most 256 places and resolves at most 1,024 entries, retired ones included.
Past either limit it answers `unknown`, with the instant before which nothing expires when it knows one.
A reader whose labels restrict the table gets `unknown` with `READER_SCOPE` whatever the table holds, unless the table is labelled by place and the scope admits every place the query names.
The answer covers time alone: to extend an earlier answer, a caller also proves that no relevant commit follows its cut.
It carries a place-wide footprint, no value witness and no recorded answer.
A complete aggregate can be watched through the derived seal or through `Interest.held_answer_with_recipe`.
Under `typed.held-aggregate-witness`, the authenticated client recipe carries the live value inputs, and the server-held dependency keeps the exact ranges and recipe digest.
The shared held live opener checks erasure custody before restoring the summary matcher on those ranges.
`WitnessInvalidated` names the cut of the earliest commit that caused it (the judged cut when only the clock did, `rtdb_tx::transact::LiveWitness::Invalidated { at }`), never a later judged head, and consumes the interest, allowing the client to read again and register a replacement under the same id.
The invalidation carries no row data.
Each selected logical place is read under the same retained cut.
Signed commits are examined in version order under the footprint matcher.
A stale definition, erase, restore or matching change invalidates the witness.
The feed also publishes restorable-floor advances (wave 46 R6): the writer's floor raise wakes it (`WriterCore::watch_restorable_floor`, through `Attachment::adapter_wait_floor_raised`), it reads the database's restorable floors unsealed (`NodeHeads::restorable_floors_unsealed`, compared only), and when any floor rose over the floors it last read, the database's own or a writer incarnation's (a retired ancestor's included), it pushes one `RestorableFloorsAdvanced` at its position, naming the live interests whose own call's principal `RestorableFloors` admits (`BoundHeads::floors_sealer`) and sealed by an admitting capability's pool signer; floors read at open are its baseline, and none admitting, nothing is pushed.
A held Changes feed also emits `RetainedFloorAdvanced` when the durable head annex's `collected_before` increases, including when a collector in another process publishes it without a row append.
The held feed checks the bound head at one-second intervals while interests are live.
The event carries the same `RetainedFloor` snapshot and signer domain as the unary read and authorizes delivery under each named live interest.
A newly registered interest receives the latest observed nonzero watermark so collection between an earlier unary read and registration cannot leave it waiting.
A `Changes` feed whose `until` is `sealed` reads the history of a terminally sealed database (`DataService::sealed_feed`).
The open is its only command: it finds the database by id, names 1 to 64 interests, every one under the request's own authority and scope, and is refused `InvalidRequest` when it names an option of a live feed.
Each page is read, authorized and released on its own, and the next page starts at its end until the feed reaches its version or, without one, a page that does not advance (`verbs_step::sealed_feed_continues`).
The sources of one owner state no last cut, so an owner-scoped range without a version is one page.
A routed frame carries a fresh keeper round of the log that the archive keeps (`FeedWitness::Archive`).
A feed of a sealed range builds the same index as a live feed.
It decodes those selections once before opening the history and uses the resulting scoped index to check the reply.
A `Read` at an exact cut of a database named by id falls to the archive when no live placement serves it (`DataService::archived_read`).
The refusal of the live placement stands where the caller has no such archive, or where the read asks for what only a writer gives: a writer epoch, a signed cut, structural epochs, recorded or unwitnessed answers, or a description (`data_step::archive_answers`).
The archive answers 1 to 64 typed queries at one exact cut of a terminally sealed database (a split's sealed parent) within its retention hold, from its pinned floor through its terminal cut; it opens the sealed head as a sealed range does and builds its page with the live read's `rtdb_adapter_server::protocol::pages::typed_read_page`.
The evidence route receives the admitted database and typed queries, and opens their authenticated section cursors under the captured head.
`erase_status` answers whether the erase a typed submit recorded is purged: once the database's erase job covered its position, and otherwise pending with its legal deadline.


## Answer completeness

Every guarantee about a read needs its answer to be exactly the rows its predicate selects at its cut.
Extra rows are the easy half: a caller can test each returned row, and Bijection's Store already does.
A missing row leaves nothing to test.

Bijection issues typed queries only: row pages (`Rows`, `PrimaryRows`, `UnitRows`), counts and totals, series, and text, vector and spatial searches.
It issues no SQL.
A point read is a row page whose range holds one key.

### Options

Line counts are production lines read from source.
Estimates are marked.

| | (a) Answer checker | (b) Narrow core | (c) Prove the operators |
| --- | --- | --- | --- |
| What is verified | A second pass that recomputes the keys of the answer's range | The decisions that say which keys are settled, which ranges are drained and what a page still owes | The row paths as they stand |
| Lines under contract | About 600 for the checker, estimated, and the merge of (b) again inside it | About 1,500 for row pages, estimated, of which about 1,100 now have contracts | About 2,700 for the primary page alone, estimated, much of it async code that Verus cannot mount |
| Added work per read | One more pass over the keys and version headers of the range, with no new fetch while the pages are cached | None. Key comparisons stay the library's, under a contract that states the verified order | None |
| Authorization | Repeats the visibility decision for each candidate | Runs after the walk: a hidden winner still settles its key | Same as (b) |
| Erased rows | Needs the same mask at the same cut | A hidden version still nominates or settles its key, and is dropped later | Same as (b) |
| Valid time | Repeats the slice computation | The cursor keeps its key for the later slices, and the row test splits them | Same as (b) |
| Staged writes | Must be given the same staged map | Clipped at the settled frontier | Same as (b) |
| Pagination | Checks one page and must still trust the chain | The chain law covers every page | Same as (b) |

Three cheap completeness proofs were considered for the checker, and none works alone.

- A fence that names each key's successor makes an insert rewrite its predecessor, and immutable runs cannot carry a fence across runs.
- A stored count per range counts keys, but an answer counts versions visible to one reader at one cut, valid time and erasure state.
- Page bounds show that a page can hold nothing before a key. That is cheap and already authenticated, and using it across several runs and the live tail is the merge of (b).

So a checker without a second pass is (b) under another name, and a checker with one doubles key work and still trusts the page inventory.

### Decision

The owner chose (b) on 22 December 2026.
Row pages go through one walk, and the engine behind it only has to report keys in order and say when it is drained.
The typed page and the Arrow page already share this walk.

The claim covers primary row pages and point reads, on the premises listed below.
Counts, totals, series and text, vector and spatial searches are outside it until each has its own argument, and so are SQL, joins and statistics.
A guarantee that needs one of them stays open.
The core grows in this order: point reads and row pages complete, then unit rows, then counts and totals, then series.
A search first needs a statement of what it promises, since an approximate index does not promise that nothing is missing.

### The first slice

[`key_walk`](../../rust/crates/typed/src/key_walk.rs) decides which ranges may follow each other, which key a source may report next, how an id condition narrows a range, which staged rows a page includes, when a page is the last and what a continuation still owes.
[`key_bound`](../../rust/crates/format/src/key_bound.rs) decides which pages may hold a key of the range, the order in which they are read, when a key is settled across unread pages and live keys, and which step a seek takes next.
The laws carry these decisions through every step of a seek: one that stops has reported every stored key up to its last, and one that drains has reported them all.
An exact point read gives the same report by another route: it derives the row's IID and reads its history unless every page is passed over.
Production calls both.
The laws are listed under [primary page completeness](../../verification/rtdb/TRACE.md#primary-page-completeness).

[`Timeline`](../../rust/crates/index/src/derive/timeline.rs) turns the resolved versions of a key into its rows: each valid instant shows the newest version that defines it, and a delete, a redaction or an expired row defines its instants and shows nothing.
Row pages, both row-image and columnar, index derivation, change images and the stop rule of a history all fold through it.
A version that no longer stands in the read's window can still be where a shown row starts.
When that version may sit in an archived run below the read's floor, the reader opens the run, so archiving never moves a row's start.
These laws are listed under [visible slices](../../verification/rtdb/TRACE.md#visible-slices-of-one-row).

What the claim still takes on trust:

- a merge keeps every version it does not elide, and a dated file is skipped only when it holds no version current at the floor;
- the writer adds every present key of a page to the page's bounds, which then enclose them by proof;
- the shell does what each step says: it takes the least live key, nominates every admitted key of the page it reads, and resolves the first settled candidates;
- a live run yields its keys in order, and one key has one IID, which the point route derives;
- a membership block names every IID on its page, and a page that a zone map skips holds nothing the query admits;
- the library orders byte slices as the verified order does ([`byte_order_keys`](../../rust/crates/scalar/src/byte_order_keys.rs));
- the planner reads each conjunct on an id as the comparison it states;
- resolving a key hands the timeline every version its shown slices depend on, newest first, and each version's header says what the version stored;
- Arrow's file decoder returns the cells that the writer encoded, from bytes that the page's digest settles ([the behaviours relied on](../../verification/rtdb/TRACE.md#a-served-page-is-the-fold-at-its-cut), Lean `RTDB.Read.ValueColumns`, Verus `event_page` and `value_columns`);
- the residual predicate means what Lean says it means.

A full second pass over the keys remains possible as a sampled audit.
It is not approved, it is not built and no production read runs one.

## Read consistency

The winning database log supplies the seat's suspend clock and quiet window at acquisition.
The seat reads that log's shared policy floor at judgment, so widening the holder rate shortens even an existing lease.
A replacement seat starts without an acknowledged send.
A serving writer that holds its head lease (`SeatedLog::has_head_lease`) confirms a linearizable read without any Logkeeper round. Logkeeper owns the lease rule (`logkeeper_contract::LeaseClock::holds`): it runs from the send of the latest quorum-acknowledged append, on a clock that counts host suspension, and ends once that elapsed time, inflated by the host's rate and the rate the acknowledging keepers signed on that acknowledgement (`VerifiedAppend::acknowledged_clock_bounds`), plus 1 ms reaches the keepers' quiet window `q`. Only the process holding the segment key can fence before `q`, so a restarted process under the same node identity cannot end the lease early.
`WriterHandle::confirm_read`, `certify_read_index` and `planned_head` send a `LeasedRead` to the writer's ordering task, which reaches it between append groups, checks the lease again and answers at its applied head (`SeatLifecycle::confirm_leased`).
The lease runs from the send of the latest quorum-acknowledged append for one quiet window less the clock-rate drift margin, and a successor's fence needs a full quiet window, so the applied head is the database's latest commit while it holds.
`RTDB.Read.HeadLease.held_lease_covers` proves this across a replacement of the writer, by a fence or by a declared loss.
Its clock premise is X-5: the writer's clock and each acknowledging keeper's clock run within their declared rates and count suspension.
A lease that lapsed before the task reached the read answers `None`, and the caller confirms the same read through a fresh round.
A writer that has observed a fence or an unknown append outcome holds no lease.

Without a lease, a single-stream read index (`WriterHandle::certify_read_index`) takes one shared Logkeeper freshness round and passes its result to the writer's ordering task.
Requests join the next round until it is sent, and a request that arrives during a probe waits for the next round.
A fresh read carries no wall-clock bound: its bound is every commit acknowledged before the read arrived, and the head comes from the round or, under the lease, from the writer.
[`confirm`](../../rust/crates/writer/src/pipeline/fresh/confirm_step.rs) answers only from an applied prefix that holds the round's head, and a reader that had to catch up asks it again.
Its answer is a `ReadThrough`, which names the database and the confirmed position.
The writer refreshes the erase ledgers before it answers, so whoever reads the prefix then checks that it still holds that position.
The writer checks its tenure, segment and applied prefix, then translates the probe's position onto the database's version line.
The resulting `ReadIndex` names the position that the probe observed, or the applied head under a lease, even if the writer has since advanced.
A followed attachment accepts the certified cut for its own database through `ReplicaRead::from_read_index` and uses the same exact-applied path as a caller's exact read.
Its live-floor and family-closure admission also applies to the certified cut.
The authenticated pool relay admits `Data.Read` under the caller's own credentials.
The serving process returns a protected page's keeper witness in `x-rtdb-relay-witness` (`floor/ceiling/deadline`, µs of keeper time): a fresh keeper round of the database it read, with the deadline capped from the round's floor.
Each relay judges that witness from its own clock sample taken before it sent the request, bounds the result by its authenticated peer's lifetime, spends it on the downstream stream before forwarding any page, and forwards the origin's witness unchanged.
The anchor retains the issuing monotonic port through the response.
One boot reading ends the inbound count and starts the outbound allowance.
The hop rounds elapsed time up at its slowest permitted rate, then rounds the remaining count down.
Every relayed window retains that port through grant, frame and stream admission.
A replacement port can show zero elapsed after a long suspend, so mixed clocks close the window even when both readings look live.
The final sample cannot account for a later pause by itself.
Physical release still requires the X-5 bound through handoff, and stream admission does not time the last byte received by a client.

A hosted `rtdb.data.v1.Data.Read` without a read selector is a certified head read, including when the client requests cut evidence or a signed cut or supplies its writer epoch.
The peer ReadIndex call checks the admitted database before certification and checks the returned cut before choosing a follower.
Ingress uses one decoded cut and query plan for local routing, authorization and reply checks.
The ingress node asks the current writer on its local attachment or through the peer-only `Data.ReadIndex` RPC.
The writer checks the caller's Read authority and any bound writer epoch, certifies one exact cut, and returns it with the database's follower fanout.
Requests share certification rounds, and an epoch-free principal can hold one outstanding round per database.
The writer checks the managed epoch and suspension in the same certification command under the probed tenure.
The ingress relays the original query directly to a follower in that fanout using one `x-rtdb-read-index-bin` value, the 16-byte database ID followed by the unsigned 64-bit big-endian position.
The header is admitted only on an authenticated same-pool relay.
If the caller requests a signed cut, the writer supplies its signed tip with the certificate, which the ingress relays as protobuf `rtdb.data.v1.SignedCut` in `x-rtdb-read-index-signed-cut-bin`.
Keeping the original request preserves its evidence and scope semantics.
The follower rechecks the certificate's database identity, the caller's authority, the live floor and family closure, and waits up to `wait_millis` (30 s at most) to apply the cut.
It answers exactly that cut, including when it has already applied a newer cut, or refuses.
Before delivery the follower rechecks the live name binding and provisioned access.
A node without an accepting follower refuses a certified read, while counting the read toward follower scale-out.
A client-pinned read without a writer epoch uses the caller's min cut or exact position (`ReadConsistency::Bounded`).
For an epoch-bound exact read, the writer certifies its tip and the authenticated follower selects only the requested prefix of that tip in the same database.
For example, an exact read at 40 with a certified tip of 42 still waits for and answers 40, even if the follower has reached 43.
A request for 43 against that certificate refuses.
Minimum cuts with an epoch stay on the writer to admit the requested floor and wait for future commits.
Submit and every publication operation reject this header before routing because the read certificate cannot constrain the ordered predecessor.
Every replica page rechecks live provisioning and name binding.
The serving process emits the route and returned position at debug level on page handoff.
Both `AtLeast` and `Exact` refuse below the live floor, and the admitted capture uses current durable masks.
An exact mirror rechecks each live masking mark, including the marks of its ancestors, before reusing its captured ledger prefix.
The writer captures the immutable masks and their ledger mark under one lock alongside the installed head and applied log position.
The first eligible probe projects those masks after releasing the mirror lock, and later probes of that installation share the projected head.
The captured head binds ledger subjects to its ancestry and recorded reflections before a scan or signed-section read applies them.
An inherited exact mark matches only sources within the common fork prefix.
A whole-subject mask on a diverged history orders a tied source before the receiving reflection.
Read revocation compares captured issuer boundaries, so distinct issuers with equal numeric marks still contribute their own recorded deadlines.
A read applies the committed family mask even when the member has no resolving entry.
SQL sessions (pgwire, Flight SQL) read only a database attached to this node's catalog, which this node writes; on any other node they are refused `lost_placement`, to be routed to the writer, so they never read a replica.
A sealed range and a read of an archive use exact cuts of a terminally sealed database, which no later commit changes.

The embedded typed change feed accepts either a completed commit or an event receipt as its exclusive cursor.
It limits commit groups, selected events and charged bytes independently, and can stop inside a wide commit.
The receipt binds the originating database, commit and pre-selection ordinal, so a client can persist it with its effects in one submit.
Embedded purge removes images in place and leaves the event at its original ordinal, with the row's name and no image, for readers authorized to see the address.
An embedded R74 keyed selection reads one exact place and a half-open range in the selected key namespace.
Declared-column positions retain their canonical lineage coordinate with the feed receipt so payload purge and history collection can remove the right postings.
The hosted owner point projection uses the ledger receipt for an exact erase.
A possible repair has its own receipt position and produces a put for each slice of valid time the ordinary mask and reader admission leave, all under that one receipt.
The embedded feed sends the same slices after its erase marker, each with its own ordinal.
The owner's radix postings map each disjoint hash prefix to original feed positions, so the reader seeks into the requested history window and merges only matching postings in receipt order.
The read uses the ordinary feed's image masking, authorization, page limits, and restore markers.
Collection removes a posting with its history entry.
Keyed pages carry their exclusive cursor as progress and make no whole-place coverage claim.
Fixed fan-out derives one to 256 equal half-open lanes over the unsigned 32-bit hash domain from the authenticated enrollment.
Every place stores one canonical map of exclusive receipt frontiers, and each lane clips that map to its derived range.
Repartition changes the layout generation and count in the same decision as the Program head while preserving the map byte for byte.
A lane with unequal constituent frontiers seeks each hash window at its own cursor before merging the receipts.
LookupWakeupLayout returns the enroller's layout and a witnessed guard from one committed root, including before the first posting.
LookupWakeupLane joins the exact pending UUID with the current generation, lane start, revision and frontiers.
For a wakeup without a key it takes the cursor of the host and answers a `WakeupMemberStart` (`writer/src/pipeline/writer/member_start.rs`): after which version every owed change lies, that the host consumed ahead of its cursor, or nothing beyond its own cursor.
It finds the commit that armed the wake by the event id, among at most 256 commits that the head names as changes of the place, and reads the slot and the consumed position from the wakeup checkpoint before that commit.
The firing gate uses the same proof, so a firing after a long quiet time states no lost history.
A sealed layout witness also guards an unchanged-count deployment.
A stale old-generation firing is converted on demand at its exact place, including through the durable fired-index sweep.
Conversion seeks each new window independently and coalesces into any current wake, preserving its event UUID.
The embedded due pass applies the same conversion to both due armed wakes and already pending wakes, publishing retirements and eligible successor firings together at the head.
Restore preserves the selected count and exact surviving frontiers under the marker generation, and fork seeds the selected count at the child birth cut.
Only canonical addresses of the selected checkpoint layout move to the restore marker generation.
Older wakes keep their original addresses and remain eligible for conversion.
Its history pin covers the least advanced frontier, and the same expiry and warning behavior applies as on ordinary Changes.
Each hosted typed row event carries a writer receipt with its commit cut and an opaque event key.
The hosted owner point reader seeks a keyed lane's constituent windows in the owner postings and merges them in original receipt order.
The attachment derives the exact place coordinate locally and admits the signed postings at the applied cut under the current family mask.
The owner's keyed read uses the same floor and restore window as ordinary Changes.
Each constituent seek starts at its exclusive frontier or at the later transport resume, with the resume receipt included when a later interest can still need it.
The certified routing caller supplies the authorized historical owner receipts and the common window bound.
`Interest.keyed_rows` names the key and hash range at an exact place, and can bind the durable guard of a wakeup lane.
`InterestRegistered.lane_cursor` carries all constituent windows when a registration binds a wakeup lane.
The host admits the signed history and requires a bound interest's transport start to cover its oldest constituent frontier.
The live projector reads keyed interests separately from the table's ordinary scans and sends each keyed receipt only to the requesting interest.
A bound interest ends if the durable enrollment or lane guard is displaced before delivery.
An independent live row-ID range can use the keyed projection without an enrollment, while a declared-column range binds an enrollment.
The owner page bounds examined matching receipts before opening point histories and returns the last examined receipt when another match exceeds the allowance.
When it exhausts the matching postings, it returns the certified upper cursor, including for a range without visible images.
The reader opens histories by the selected IIDs and runs the ordinary masking, visibility and before-image projection at those receipts.
Missing images can produce markers under the same signed visibility admission as the unkeyed feed.
The hosted key uses the event's retained identity and ordinal, independently of any before or after image and the interest that reads it.
A data.v1 stream can request event pages, which bound both delivered event count and encoded row-group bytes.
`typed.range-completeness` names the half-open storage-key range of each explicit place and the inclusive version fully delivered under its interest.
A range reports progress when it has no selected events, and the final partial commit is excluded from all range marks on that page.
Hosted and embedded use the same conversion from a delivered cursor to range coverage.
A feed for one named range uses only the streams responsible for that range over the version window, including historical owners, carried history and any sub-place cells.
Hash-range splitting uses the clipped owner windows in the cut certificate, with whole authenticated placement leaves available separately for exact point proofs.
One page of several interests uses their common delivered cursor.
A page ending within a commit names its last event key and interest id.
The history reader skips earlier event receipts before materializing their images and leaves the boundary receipt eligible for higher interest ids.
The client reopens with the same interest identities if it resumes a partial commit across streams.
Event positions preserve writer order, and a range erase precedes the replacement images that rebuild its range.
A positioned row change uses the visibility declaration at its version, also for the images that it replaces.
Rows written before the newest drop of the table are neither replaced images nor survivors of an erase.
`feeds/definitions.rs` gives each hosted page the definition it reads rows under and ends the page before the next drop.
It also adds one schema event per commit that changed what a reader of the table is shown, ahead of the commit's rows (`TableDef::shows_rows_as` draws the line).
`rust/proto/data/changes.proto` states the rule for a kind that is added to the typed feed later.
An unknown arm of a oneof decodes as an absent one, so an older client fails on an unknown event but does not notice an unknown `left_out`.
A new kind therefore has a feature, and a call that does not name it never receives the kind.
No kind needs one today, so no code judges it yet: the first new arm brings the check with it.
The embedded engine stores the same event with the commit (`State::apply`) and ends a page before a drop in the same way (`before_drop`).
A scoped delete or erase checks for earlier readable puts by version, including puts that share its system time.
Where a retained address is available after erasure, the row event can carry that address and its original writer receipt with no images.
Both use the same family admission and recheck it before releasing a page.
A later family erase applies to unsharded sealed reads at every retained cut, including when the sealed member cannot append.
Held query and typed answer delivery check the current family closure against the captured one and refuse if it advanced.
Speculative typed reads admit their published position against the live floor and apply the same family mask before reading rows.
Delivery rechecks the live floor, the captured family closure and the speculative generation without joining the writer queue.
In-flight admission also checks the recorded deadline of each newly closed unit, including an issuer's erase with no matching row coordinates.
Decoded typed history and SQL scans compare put attachments to the unit digests in their admitted family mask.
A unit match becomes a tombstone at the original version's coordinate and valid-time interval before row selection.
Projected reads fetch the unit column for the mask even when the caller omits it.
An unsharded feed page uses the same admission and rechecks the closure before delivery.
A put masked by its attachment carries a payload-free tombstone, and its original writer receipt can be emitted where the address is independently admitted.
An open typed feed holds its first page's inherited mask and rechecks it on each page and during the 30-second applied wait.
A new ancestor mask ends the stream with `ReadOvertaken`. It is no loss of history: the same read can be sent again.
A reader that keeps rows of earlier pages rebuilds them from a fresh snapshot first, because the mask can have taken some.
The ancestor's commit keeps its own position outside the member's version line.
Signed sections apply the same mask to assertions and retractions by the original version's IID, system time and ordinal.
The reader checks the attachment column in candidate segments, including where the retraction lives in another segment.
Only a negative authenticated unit filter rules out a segment before the check.
For an inherited unit mask, text reads use exact masked section summaries when epoch evidence cannot account for fork-local versions.

## Followed reads

A caller-bounded or writer-certified pool read may be served from a followed handle: a read-only seat and the `rtdb-cell::replica` `Replica` Active Object that owns its `rtdb-tx` `Follower`.
The replica waits on the database's log for a record past the position it applied, folds the log through the one replay fold, and publishes an `AppliedHead` Monitor with the database's erase masks applied; no reader drives it.
A read naming the least cut it must see (`ReadRequest.min_cut`) is answered at the follower's admitted cut, its applied head once that head is at or above the min cut, and a read naming an exact position (`ReadRequest.at`) at that position once the replica has applied it; either waits at most the read's `wait_millis` (30 s at most), and is never answered below its cut: a follower still behind refuses `rtdb/basis-ahead`, answered `Unavailable`, to be retried.
The follower folds the same head a writer does, visibility history included, so it serves every database.
An erase stages no event for its rows, and the masks hide them only once its ledger entry is there, which the writer writes after the commit.
So a replica that folded an erase of its database publishes no new head before its masks hold that erase, and reads the ledgers for it itself.
Until then readers get the last cut before the erase: right, only older, for milliseconds as a rule and for as long as the writer cannot reach the ledger.
A read that asks for a later cut waits, and is then refused `rtdb/basis-ahead`.
A follower's reported lag stays true, because it compares the writer's head with the cut that answers.
The older cut holds rows that an erase took, so it lasts at most ten minutes.
Then the replica ends and drops its rows, and every read of the database at a follower is refused `rtdb/follower-unavailable` until the entry is there, because a new replica opens over the erase and has no cut before it.
Reads at the writer are refused for the same time.
A cut view and a dormant fork member read a seat without a writer, and refuse with `rtdb/erase-unfinished` at once.
`rtdb-cell::followers::Followers` (Monitor Object) holds a process's followed databases, one replica per database shared by its readers, at most `AdmissionOptions::max_followed`, dropping the least recently read first.
A replica follows the one writer segment it opened on: once a successor fences that segment, or when it opened on a parked database, it ends, and the next read follows the database afresh from its current head.
`rtdb-cell::pool_reads::PoolReads` (Passive Object) is a pool member's reads of databases it may not write: the name's `name/` binding or the database's id, the tenant's provisioned access, the birth feed key a capability must cover, and the `Followers` that serve them.
It reads no seat: a followed reader's scope check (`ScopeFilter`) holds the pool and the database's own log, and checks the caller's capability pool, and a certified read preserves any epoch in the original call.
A pool may run read followers (`rtdb run` with a `follower` process section, `rtdb-host::follower`): processes that advertise `MemberRole::Follower`, open the storage domain read-only (`rtdb-cell::read_only_reclaim`, a shared key service, no retirement) and serve only followed reads.
A stateless analytical reader is not a read follower: it advertises `MemberRole::AnalyticalReader`, takes no relayed read and keeps no followed database (see [Disaggregated stateless analytical readers](#disaggregated-stateless-analytical-readers)).
A node's `PoolAdapter::reader` counts a caller-bounded read as its pool's read demand (`rtdb-host::read_demand`) and asks `Mover::read_follower` for the database's followers, ranked by `PoolView::followers`, and relays the read to the first that accepts the peer adapter exchange (`ReaderTarget::Peer`, `rtdb-adapter-server` `relay_read`); a relayed read is served where it lands, and a node with no accepting follower serves the read from its own replica (`ReaderTarget::Replica`).
For a local replica, the adapter transfers the node's request lease into the reply stream so completion or cancellation releases the charge.
An eligible head or scoped exact read contributes demand once at the writer, including when no follower is visible.
Only the originating node chooses placement, so a writer with a different membership view can certify without relaying again.
For certified reads the demand ticket rotates the primary within the placed prefix.
Only a failed peer connection permits another dial, up to two sequential dials total.
With width one the second rendezvous rank is a standby.
After dispatch a lag, retention, access or fencing refusal stays with that exchange.
A writer-certified position pushed over this relay wakes the same followed handle that serves the read when its applied basis is behind.
For example, a certified exact 40 with writer tip 42 wakes a replica at 39 and still selects 40 even if log catch-up reaches 43.
One watch value coalesces increasing positions per replica, with no second log reader, per-request queue or extra writer RPC.
Only Logkeeper catch-up advances the replica.
The position supplies neither a segment LSN nor quorum evidence.
Polling continues between reads and after transient failures with the existing backoff.
A replacement handle starts with no pending hint.
On a successful profiled page each QueryWork reports served_by_replica from the serving attachment.
True includes both a node's own followed handle and a dedicated follower.
False indicates catalog execution.
Missing work or a missing field leaves the route unknown.
The relay preserves the field, so a client racing exact copies observes only the selected page and cannot infer total attempts or fleet size.
A follower's role is its certificate's, never its configuration's: the issuance function certifies the task role `rtdb.<cell>.<pool>.follower` as `PoolRole::Follower`, the one role a certificate names (`urn:rtdb:role:follower`), `rtdb-host::assemble` refuses `rtdb.host/certificate-role` to start a follower under a member's certificate or a node, worker or control process under a follower's, `Mover::read_follower` relays only to a peer certified as a follower, and `rtdb-cell::peer::admits` refuses every peer request from one.
Its AWS deploy is the `rtdb-pool` `<pool>-follower` service, sized by the read demand its pool's nodes publish, from zero to RTDB's ceiling (`control-plane.md`, "Follower count"), under a role granted a node's reads and no write but its own member record; it opens its pool's session-state key and never stages it.
A follower's `FollowerAdapter` refuses writes, change feeds and linearizable reads `FOLLOWER_READS_ONLY`; its peer `FollowerHandler` (`rtdb-edge::relay`) accepts relays only from its pool's current nodes, and none once it drains.



## Answer release authority

Putting an answer's bytes on a client transport is a protected effect (`spec/trust.allium`: a protected effect reached from a client entry requires a phase-current consumer of the exact Permit).
This section records how release is gated, the endgame in which every release spends a move-only authority, and the cutover that reaches it; each stage lands as a hard cutover that updates this section, `spec/read.allium` and `spec/trust.allium` in the same commit.

### The release authority

- `rtdb_trust::release::AnswerRelease` is the authority to put one answer page on a client transport.
  It is move-only and its fields are private: the windows its authorities leave, each `allowance` from one scheduling tick and one suspend-counting sample beside it (`bijection_effects::SuspendSample`): the wall clock for a permit whose chain expiry is a wall instant, the suspend-counting clock for a relayed answer.
  A capability's release also carries the freshness of the root observation that admitted it, counted through a host suspend from before that observation, so a root removed while the host slept releases nothing after the wake even if the wall clock was stepped back.
  `AnswerRelease::and` joins the releases of a page that reads several databases, keeping every window of each.
- The complete list of mints, each consuming a reviewed authority by value:
  1. `Authorized<DatabaseTarget>::into_answer_release`, which requires Read on the chain it was advanced for and is bounded by the earlier of the permit's freshness and the chain's expiry.
  2. `Authorized<MemberPageTarget>::into_answer_release`, for a family member page, whose permit `AdmittedCapability::authorize_member_page` admits at the current root observation once the member's owner grant holds; it is bounded the same way.
  3. `Authorized<FootprintTarget>::into_answer_release` consumes the permit that `AdmittedCapability::authorize_footprint` issues for ReadFootprint on the whole database birth in its own pool at the current root observation.
     Root freshness and chain expiry bound the release.
  4. `rtdb_principal::ConfiguredRead::into_answer_release` consumes a configured read admitted by `Principal::configured_read`.
  5. `rtdb_principal::ConfiguredFootprint::into_answer_release` consumes a whole-database ReadFootprint grant admitted by `Principal::configured_footprint`.
     Both configured consumers call `AnswerRelease::for_configured_read` because configured grants carry no window of their own.
  6. `AnswerRelease::relayed` consumes one `RelayPeer` from the authenticated connection, the origin's keeper witness the answer carries (`rtdb_value::relay::RelayWitness`, Logkeeper's `law::RelayWitness`) and the hop's `bijection_effects::RelayAnchor`, sampled before it sent the request.
     It takes the earliest of the witness's allowance, the peer certificate's credential allowance and 30 seconds from the local clock sample.
     The certificate is a catalog `Credential` (a lease pending at its `not_after`, carried by `RelayPeer` as a fence in µs) judged live on the same carried witness (`rtdb_value::relay::release_allowance`, Logkeeper `law::RelayWitness::release_margin_us`), never against the host wall clock or the handshake's wall-derived cutoff.
     The window is monotonic-only: it is sampled on the scheduling clock and the suspend-counting clock (`SuspendSample::ThroughSuspend`), and a port without a suspend-counting clock mints none.
     The allowance is Logkeeper's judgement of the witness carried forward by what the hop's count since its anchor can stand for at the slowest rate Premise ledger X-5 admits (`rtdb_value::relay::hop_allowance`), so a hop never re-arms its origin's window and no host wall clock judges it (spec/erasure.allium, Read-time family admission).
     The adapter enables Trust's `relay` feature to use the private proof owned by `rtdb-identity`.
  7. `Authorized<DirectoryPageTarget>::into_answer_release` consumes the permit that `AdmittedCapability::authorize_directory_page` issues for one selection at the current root observation.
     Root freshness and chain expiry bound the release.
     `DirectoryRead` distinguishes covered feed intervals in the serving pool, deadline discovery with unrestricted Read and every disclosed birth covered, a route with its destination pool and database birth covered, and a cell-wide journal read.
  8. `rtdb_principal::FenceEnrollmentRead::into_answer_release` consumes the authenticated actor's permit for its own enrollment page.
     A capability actor spends the current root observation under both deadlines through `AnswerRelease::for_fence_enrollments`.
     A proved configured actor uses `AnswerRelease::for_configured_read`.
- The complete list of consumers, the only functions that accept an answer page for a client transport:
  - pgwire: `DeliveryGrant::deliver(release, handoff, work)`, which bounds the entered handoff by the earlier of the grant's own deadline and every window of the release.
  - HTTP/2, a bounded answer: `StreamEgress::admit(grant, release, relay)`, which admits the grant to its own call's stream under the earliest of the relayed cutoff and every window of the release.
  - `StreamEgress::admit_relay(release, cutoff)` spends a bounded release when custody remains upstream.
    The announced cutoff can only shorten the release's windows.
  - HTTP/2, a long-lived stream: `ReleasedFrames::cleared(frames, release, monotonic, wall)`, which lets one batch of the stream's frames into it until the earliest window of the release, or one answer window, lapses (see Per-stream release).
    A unary answer is a single-frame batch.
    `UnaryAnswer` carries the reply with the release its read minted, and the Data and Cell services share `protocol::release::released_reply` to spend it before returning the reply.
- Every page consumes a release minted for it after its authority advanced:
  - adapter `Data.Read` and `PlaceCensus` pages, from the call's advanced exact permit or configured grant (`ReadCall::answer_release`);
  - Native SQL and Native Changes pages, from the session admission `Admitted::check_query_delivery` consumes, and exact replica pages from `ReplicaAdmission::into_answer_release`;
  - Flight SQL query pages, from the joint release of every database the retained statement reads (`Node::admit_retained_statement`);
  - pgwire result, `RETURNING` and `COPY TO` pages, from the session's current Read admission of its own placement (`Session::answer_release`);
  - family member pages and descendant binding probes read here, from the member page permit;
  - relayed reads, place censuses, member pages and probes, and each routed Changes frame, from the server certificate proved on the exact connection to the target data pool;
  - adapter `Data.Changes` pages, local and owner-scoped, from the joint release every active interest authority mints after the page's snapshot (`ReadCall::interest_release_after_snapshot`, and the owner binding's reader permit in `OwnerAuthority::release_reader`); an interest whose release fails ends the page as a lapsed authority, as its check did before;
  - adapter pages of an archive, of a read and of a sealed range, local and owner-scoped, from the caller's authority re-confirmed after the read (`BoundHeads::sealed_read_release`): a capability's Read permit on the database's birth in its own pool at the current root observation (`PoolWatch::release_sealed_page`), or a configured account's current grant on the published name; the owner-scoped route mints the opener's reader permit where it re-checked it.
    The permit only releases: the page's scope stays the one the pool watch's interval check admitted, which it re-confirms with the hold.
  - Each successful `Heads` entry consumes a configured whole read after confirmation, including the incarnation and generation evidence.
    `ConfirmScopes` and `Heads` use `UnaryAnswer::batch` to keep all successful releases in request order alongside any refusals.
    Empty and refusal-only batches carry no database answers.
  - `SealsAfter`, `RestoreChain`, `ServingScope` and each confirmed scope use `BoundHeads::directory_release` after the observation, including any recovery coverage.
    It confirms the pool and obtains the current database permit or whole configured grant.
    `ForkFilterOpening` rechecks the child's pool and takes the child's birth key only for a member that the audience of the child admits, or that of its parent before the attach.
  - `WakeupDebt` and `PendingRowDues` (including restored and redacted results) consume `BoundHeads::sealed_read_release` after the read and its scope checks.
    `ListFenceEnrollments` reports disposal observed at database heads, so it revalidates the principal and releases the listing under the same stable actor that selected the lineage.
  - `ArmedDeadlines` and `FiredDeadlines` check the admitted pool and every disclosed database birth again after selection.
    Even an empty page needs a directory release.
    `FeedPosition` and `PoolWatch` release the selected intervals after observation.
  - `DatabaseRoute` releases the confirmed route under the capability's destination ceiling and birth coverage or the configured whole read.
    `RouteChanges` and `RouteSnapshot` require a fresh whole-cell journal permit, including for a cursor floor.
  - `RetainedFloor`, `RestorableFloors`, `RetainedFootprint` and `LogicalCensus` from the exact footprint permit or the configured grant on the bound name that `FootprintGrant::release` obtains after each observation.
    `UnaryAnswer::batch` joins every successful entry's release, including a changed census head or an unknown bound, while preserving the order of answers and refusals.
    Only a batch with no answers has no release.
    `DataService::released_directory` spends the release through `released_reply` after evidence validation.
  - `RestorableFloorsAdvanced` and `RetainedFloorAdvanced` from the joint release of the interest authorities that `BoundHeads::floors_sealer` admits after the observation.
    `FeedPort::floor_delivery` selects one admitting capability's pool signer when available and retains every admitting authority's window.
  - The writer-port unary reads (`ReadFences`, `LookupWakeupLane`, `LookupWakeupLayout`), from `ReadCall::answer_release` after the capture.
    `unary_writer_read` accepts only a `UnaryAnswer`, and `ReadRecoveryCertificate` returns no answer.
    A reply relayed from a peer writer carries the witness its origin took for it (`UnaryAnswer::relay_cutoff`, then `origin_witness`).
    The relaying hop judges that witness from its own anchor, spends the resulting release on the call's egress (`RelayAnswer`), and forwards the witness only on a routed call.
    A reply with no live witness is refused.
    The cell ingress requires the same witness of these reads.
    The cost is one joined keeper round for each reply that a hop relays, and none for a reply served to its own caller.
- `rtdb_database::delivery::cleared` ties the erasure closure check to the value it covers.
  `Answer<T>` pairs a computed answer with its own view and only `Answer::clear`, which rechecks that view's closure, yields a `Cleared<T>`.
  `Cleared::unerasable` is the other mint: it names why no erase can reach the reply (`NoErasable`).
  A capture that holds its basis instead clears its page through `DatabaseHandle::clear_family` (sealed databases and owner archives) or `HostedDatabase::adapter_clear_feed` (a live feed's own baseline), and `Cleared::relayed` marks a frame its origin already cleared.
  Every unary answer of the Data and Cell services (`UnaryAnswer`), every watch batch and every change feed frame (`FeedFrame::Released`) requires it, and `ReleasedFrames::cleared` holds the custody it carries until the last frame has entered the stream.
  `Cleared::judged` names a check made outside the view a value was read from (`Judged`), and `HeadAccess::clear_deadlines` is its only caller.
  It clears the armed and fired deadline lists and the row dues of a pool feed page.
  A listed deadline leaves only if its database's head still holds that event in the row's slot, and for a member that inherits erases, only if the row itself stands under the family mask in force.
  Each distinct database of a page is judged once: one read of its birth record, one head read and one slot read for each listed deadline.
  A database that founded its fork family inherits no erase and costs nothing more: its own erase ends the slot in the same append (Lean `RTDB.Erase.StandingSlot`).
  Any other member costs one admission of the family mask, one row read for each listed deadline and one recheck of the mask, at a head no older than the one its slots were read at.
  A node reads those rows from the replica its pool reads follow (`PoolReads::fresh_read`): concurrent pages share one open, and a later page catches the replica up instead of replaying it, until the head register changes version.
  A process that follows none opens a cut view, which replays from the recorded root to that head, and closes it before it judges the next member.
  A page opens at most `FORK_OPENS_PER_PAGE` (8) members the node does not already follow, and the unflushed-log quota of each bounds its replay.
  Past that an armed or fired page refuses `rtdb.cell/deadline-page-forks`, which is retryable and always served at a limit of 8, and a pool feed page names those members among the databases it clipped.
  A database that cannot be judged now (no open head in the pool, no birth record, or a member that is quarantined, moving or changing its suspension) has none of its deadlines listed, and a pool feed page names it among the databases it clipped.
  A logical census confirms the recorded masks its totals were computed under as its last step (`Cleared::under_recorded_masks`) and refuses `rtdb.census/masks-changed` otherwise.
  The live typed and SQL reads need the same evidence: `StreamEgress::admit` and `DeliveryGrant::deliver` take a `DeliveryGrant`, and custody (`UnjudgedGrant`) becomes one only by consuming a `Cleared`.
  Every grant of a streamed answer comes from one of two owners: `AnswerRead::grant`, which rechecks the family closure of a typed read, or `QueryDelivery::grant`, which asks the statement's `QueryDeliveryGuard`.
  Flight SQL statements on an attached database, both `rtdb.v1` change feeds and pgwire are opened with `HeldQueryDelivery` as that guard.
  `ReadSettings::at` requires the guard, so a statement opened without one says why (`Unguarded`), and its own grant refuses `rtdb.multi/unguarded-delivery`.
  An `rtdb.v1` query is opened with `Unguarded::Transport`: `check_target_delivery` judges each of its frames beside the release and returns the evidence its grant consumes.
  A Flight statement on an analytical reader node is opened with `ViewedQueryDelivery` as that guard.
  Its cut view never advances, so the statement keeps the view until its last batch and judges each frame against the erase ledgers of its chain (`DatabaseHandle::check_erased_since`), at the same cost per frame as an attached statement.
- `Data.Place` carries no database answer: it computes the catalog's declared cell for a key the caller supplies and reads no row, so it takes no release.
- `PoolEnvelope` reports pool limits, headroom and writer capacity, and `GrantRoots` publishes public verification material.
  Neither reads database state, so neither takes a release.
- `ReadFenceActor` derives only the authenticated caller's identity.
  It takes no release, as do lineage mutation receipts, subscription acknowledgements and plain refusals.
  The ledger name used to route a swap stays internal.
- Flight SQL action replies carry no database answer: their grant held no protected read and bounded nothing, so they take no release and pass no answer egress.
- The C interface's retained-delivery claim admits the statement's release and drops it: in-process delivery is not a client transport.
- A configured account's read decision stays in `rtdb-principal`, which owns configured accounts; moving `AccessPolicy` into `rtdb-trust` would place node configuration below database serving.
  Trust still owns every bounded mint, and the checker confines the one unbounded mint to the configured account and enrollment consumers.

The cell owns a separate authority for storage reads during peer lifecycle work.
Only `NodeHandler::handle` mints `HostLifecycleRead<T>` through its private `admitted` constructor after peer admission.
The value owns one request and moves into one of two consumers.

- `LifecycleActs::seal_peer_terminal` consumes a `TerminalSeal` from Control or a live member of this pool before inspecting terminal evidence.
- `Seats::recover_fences` consumes a `FenceRecoveryRequest` from Control before opening the committed fold for a ledger or directory scan.

Neither consumer mints an answer release.

### Remaining release gates

- The local pool desk reaches the shared seal implementation on its own admission, outside both peer consumers.
  Its client paths still require independent authorization evidence in the release graph.
- A call's body passes every frame when the call admitted nothing, and `DeliveryIo` passes a write with no entered handoff: a body cannot tell an answer frame from a refusal, so the release-path checker, not the body, mediates that every answer is admitted.
- A `ReadLease` provider cutoff comes nearer by any time the host was suspended, so a woken process begins no file read and releases no answer past its window.

### Endgame

- A host lifecycle read admits only storage reads for its operation, with no authority over client delivery, staging or ordering.
- Every answer-bearing HTTP/2 response is built only from released frames, per stream, because HTTP/2 multiplexes control and answer frames on one byte stream; an answer frame with no release is unrepresentable rather than checked.
- A floor observation enters the stream only with the joint footprint release for the interests named in that observation.
  The seal authenticates the evidence and the release bounds its delivery.
- Each local heads answer carries its own release to the serving handler.
  A watch event or pool page cannot enter the reply queue without its release, and any relay must separately prove the serving peer.
- `rtdb-delivery` stays free of Trust and enforces the deadlines it is given.

### Per-stream release

Peer lifecycle authority ends with the operation and cannot enter a call's stream as a release.
HTTP/2 multiplexes every call on a connection over one byte stream, so the answer egress is per stream, not per connection.
The gRPC router (`rtdb_grpc::router`) and the cell ingress give each call its own `StreamEgress` and fence the call's response body with it (`rtdb_grpc::egress::fenced`).
The handler admits each bounded answer's grant and release there.
For relays, the dialer keeps the admitted `CellChannel` through placement and the protocol opening.
`CellChannel::relay_member` requires a certified member of the requested data pool in this cell.
Only `Data.Read` may use `read_relay` for a placed read follower of the same pool.
Ingress caches a `PoolChannel` with its `RelaySession` and uses a single-use connector so a replacement connection must authenticate again.
A relay spends the proof for the answer before returning it and forwards only the bounded deadline when requested.
For a cross-pool family scan, ingress admits the target member's release on the client stream before sending the step to the root.
The root releases its scan under its own current member page permit shortened by the returned cutoff.
Ingress then admits the root's reply on the same stream.
The body checks the egress's `EgressGate` before it polls for a frame and again before it hands one on, and ends its stream with an `ANSWER_EGRESS` error once the stream's earliest admitted cutoff, or any admitted grant, has lapsed.
The body holds the grants its call admitted until it is dropped.
One stream's lapsed answer ends only that stream; the others on its connection keep their own windows.

A stream's admitted cutoff only moves earlier, so a long-lived stream releases each batch of its frames by its own release instead:

- A watch session carries a `WatchFrame::Event` with its database release or a `WatchFrame::Page` with its interval release.
  Outside the writer, production reads the applied head only as an `AppliedFrontier`: its positions, fence floors and history flag, and no row or catalog.
  A row is read from a head that a fresh read admission masks, with every ancestor's mark read afresh (`AncestorMarks::Fresh`).
  The database subscription rechecks each pending event.
  The pool feed releases each page after projecting row dues and counter wakes, including each fragment of a split delivery, before queuing it.
  `cell::service::watch_reply` spends each through `released_reply` and `ReleasedFrames` when the stream pulls it.
  A queued answer whose window has lapsed ends the stream.
  Only subscription acknowledgements and typed refusals omit the release.
- `verbs::change_feed` yields `FeedFrame`s: a control reply, or a page, the witness invalidations it drains and a restore marker as one `FeedFrame::Released` batch with the page's joint release.
- Each floor advance has its own single-frame `FeedFrame::Released` batch.
  A retained-floor catch-up names only the newly registered interest and consumes only its authority's footprint release.
  If no eligible authority admits the observation or sealing fails, the feed sends no advance.
- The data service's `released_feed` turns each batch into `ReleasedFrames`, bounded by the release's earliest window and one answer window from the release, so a configured reader's batch is bounded too.
- A routed feed carries `ChangesReply.relay_witness` on every frame because a single response header cannot express successive batch witnesses.
  The source takes a fresh keeper round of its database for each batch, capped from its floor by the batch's cutoff, or by one answer window for a control.
  Both the writer relay and cell ingress use `relayed_feed`, anchored when the feed opened, to judge the meet of the witnesses received so far (`RelayWitness::meet`: the first ceiling, the latest floor) and spend a new proof through `ReleasedFrames` for each incoming frame.
  A missing or past witness ends the stream, and only a forwarding hop receives the origin's witness, unchanged.
- A frame enters its HTTP/2 stream when the response body pulls it, and `ReleasedFrames::next_frame` refuses it, and every frame left in its batch, once that bound has lapsed; the refusal ends the stream with a status.
- A control frame whose reply carries rows, a cut, floor evidence or witness state (`change_feed::answers`) is refused: only a release lets an answer into the stream.

What a stream can still emit after its window is bounded, not zero.
hyper pulls the next body chunk only once h2 has accepted the previous one, so frames that entered before the window lapsed may still be written after it, up to h2's per-stream send buffer (hyper's default 400 KiB; tonic does not expose it) and one encoded chunk.
A socket-level fence wrote nothing after the earliest cutoff of any stream, but only by ending every stream of the connection at that cutoff; serving each call on its own connection would keep that exact fence at the cost of a connection per call.

### Authorization checker

The release-path checker (`verification/authz`) knows `AnswerRelease` as an authority type that carries the `release` effect.
The checker admits `RelaySession::answer` as the sole constructor of `RelayPeer` and `AnswerRelease::relayed` as its by-value consumer.
`DeliveryGrant::deliver`, `StreamEgress::admit`, `StreamEgress::admit_relay` and `ReleasedFrames::cleared` are release effects that spend it: each is mediated on its own when its compiled signature takes the type by value.
The type is constructed only by its reviewed constructors, and only where `release` is already admitted, which is inside the reviewed consumers above.
For heads it admits `authorize_directory_page` and `Principal::fence_enrollment_read` as permit constructors and their by-value `into_answer_release` consumers for release alone.
The same `ReleasedFrames::cleared` boundary spends unary answers and each watch batch.
For footprints the checker admits `authorize_footprint` and `Principal::configured_footprint` as permit constructors and reviews the two by-value `into_answer_release` consumers for the release effect alone.
The same `ReleasedFrames::cleared` boundary spends both unary footprint and change feed floor releases.
`DeliveryIo` socket writes and the frames an `EgressBody` hands on are not modelled as release effects, because no handler reaches them: the connection task writes after a queued handoff, and the body only gates what its call admitted.

The checker reviews `HostLifecycleRead` as an `internal` authority with a host-only constructor.
The exact owned argument, including its request type, admits `read` only within the matching host consumer's call subtree.
An async consumer must capture that argument by value in its own compiler-generated body, including when its caller reaches the body directly by polling or dropping the future.
Closed dispatch follows terminal evidence through `get_tagged` and sealed fence recovery through `read` to both S3 and filesystem storage.
The release export must confirm both paths and the absence of client, relayed and public paths to the constructor and consumers.

### Cutover

| Stage | Change | Status |
| --- | --- | --- |
| 1 | `AnswerRelease` with its permit, member page and configured mints; every page that `DeliveryGrant::deliver` or the connection egress hands off consumes one; the checker's authority types | landed |
| 2a | Per-stream release (`ReleasedFrames`, `FeedFrame`); local and owner-scoped `Data.Changes` pages released by their interests' joint release | landed |
| 2b | The pages of a sealed database released by a Read permit at the current root observation or the configured grant (`UnaryAnswer`); `Place` recorded as no answer | landed |
| 2c | A `StreamEgress` per call, polled by its fenced response body; the connection egress and its socket fence removed | landed |
| 2d | Host-only read authority for peer terminal seals and fence recovery | implemented, release export pending |
| 3 | Relays, relayed `Data.Changes` included, mint from the authenticated peer; `restrict` removed | landed |
| 4a | Footprint permits release unary footprint answers and feed floor advances | landed |
| 4b | Heads directory, deadline, counter and enrollment answers released after observation, with a separate release per watch batch | landed |

## Protected rows

After database admission, the principal supplies its effective ScopeFilter from the configured grant or capability leaf.
The one rule in `rtdb_value::scope` combines the filter with the table's tag column at the admitted cut ([Opaque scope isolation](trust.md#opaque-scope-isolation)).
Session admits native requests through `ServiceAdmission` and keeps the selected reader scope and coordinate interpretation private to that admission.
Native queries and change-feed reads use the stored reader scope where they open the database's main coordinates.
Typed reads select that declaration and the index generation by the admitted cut's version, including when a later commit has the same system time.
Queries without ReadProtected filter the rows of governed tables.
A decision uses the same visibility rule through `DecisionScope`, which returns a typed refusal when it encounters an unreadable version.
The typed submission judge applies this to the rows and change images read by guards and to the predecessor of a bounded add.
SQL mutation resolution and reads recorded in a read-write transaction's OCC claim use decision visibility.
Session uses the same `Principal::decision_visibility` projection as typed Submit and Publish for native transactions, SQL write admission and tracked reads.
The effective reader scope determines row readability, while the Write right and raw write-label coverage determine write authority.
The ordered writer applies the same authority when it checks an OCC claim, so a change that introduces an unreadable version cannot produce a usable write decision.


A restricted decision examines stored winners before content or join filters can affect its answer.
Restricted SQL table reads use the partition resolver, which applies visibility while resolving winning versions.
A label-coverage restriction also filters governed winners whose nonempty binary label is outside its read set.
Typed reads and the SQL partition resolver apply visibility before projections, predicates, limits or aggregates.
For label-restricted typed totals and text scoring, index entries name candidate rows for the same visibility resolver.
The signed contributions of admitted versions determine totals and corpus statistics, and an unrestricted total reads its sections directly.
A cached index block may contribute as a whole only when all its versions are admitted and none is erased.
An invisible winning version still shadows the versions it supersedes.
Live, replica and sealed typed reads return one `QueryWork` per query in request order when `report_work` is set.
An admitted refusal carries the work already completed in `Refusal.work` under the same reader and erasure checks.
Data Read requires unrestricted visibility at ingress while its responses describe the raw database cut, work and evidence.
Native scoped queries retain their ordinary row answer at the latest view and omit the progress fields from the trailer.
Scoped requests for explicit cut selection, tracking, pagination or applied positions receive the row-visibility refusal.
Its reported row payload count is zero.
This contract is advertised as `typed.refusal-query-work`.
The typed engine counts logical inputs after R18 visibility and the admitted R52 family erase mask.
`exact_fallback` names why a ranking that allowed approximation was answered exactly, and is unset when the request required an exact ranking or the answer is approximate.
The reason depends on the reader's own labels and on the routers of admitted places only.
`member_roots` counts distinct destinations of the admitted indexed place set before data predicates or pagination, including those without matching data.

`Read` admits at most 4 MiB of encoded protobuf per request across all queries and their explicit places and families, with a separate allowance for sealed section cursors.
The receive ceiling includes a maximum section cursor and its framing, and the query budget still charges wire bytes Prost discards.
The byte count includes unknown or repeated fields that protobuf normalization would discard.
Continuation routing derives the exact cut without adding fields to the request.
The adapter reports `LimitExceeded(ReadRequestBytes)` with the byte limit before admitting an oversized query.
This contract is advertised as `typed.read-request-bytes`.
The same byte limit bounds the sealed answer recipe, including its authentication framing, so every recipe issued for an answer fits the replay budget of a Submit.
`ReadRequest.max_page_bytes` lets callers attach a positive byte ceiling to each materialized output page (rows plus side metadata including cursors, footprints, and ranked metadata) without clamping internal corpus index scanning.
`evaluate_pages` marks the slots inserted by fusion expansion so that only component inputs bypass this ceiling.
An ordinary sibling still selects a bounded prefix in `answer_at`, even when the same probe also appears inside fusion.
Zero `max_page_bytes` is refused `InvalidRequest`.
When a single indivisible hit or page metadata exceeds `max_page_bytes`, the engine refuses `LimitExceeded(PageBytes)` carrying only the caller's own ceiling before copying the oversized row, without disclosing hidden row sizes.
A page of rows refused for its first row also says how many bytes that row needs (`first_row_exceeds_page`): the reader may see the row, and can raise the ceiling once.
The materialized estimates fund selection and early refusal. RTDB's `AnswerCharge` judges each finished answer in both engines and in readers that retain Arrow batches.
It uses the original row image before client projection, the same footprint size for a native and sealed dependency, and all side cursors, ranked metadata, component reports and contributor frames.
Columnar readers count values and units independently of batch splitting, padding and retained buffer capacity.
Live and sealed deliveries separately compare the completed protobuf page, including recipes, definitions, work, audit and clock evidence, to the server transport limit.
That limit also applies to the enclosing gRPC message. A batch of individually fitting answers can exceed a single answer's ceiling and still be delivered.
Equality fits in both decisions. An oversize delivery stops without a cursor and identifies the limit that failed.
Re-trimming after recording would change the authenticated answer.
A refusal or interruption here can leave retained bodies and does not retract any earlier delivered page.
This contract is advertised as `typed.read-page-bytes`.
Reads without a place set or without access to the data table report zero member roots.
A summary reports live inputs, and `rows_returned` counts row payloads rather than the contents of scalar or grouped results.
`sections_read` counts contributing logical index views and is independent of files and compaction.
The query's server time covers serving at the admitted cut and includes the shared seek for queries served from the same seek.
The flag is outside query identity, cut admission, delivery evidence and memory charging.
The executor identifies the evaluator that produced the answer. A rejected coverage plan leaves the
actual fallback evaluator in the report. Late materialization can finish without a base seek.
Primary Arrow filtering records mask execution even for an empty batch. Columnar transport alone
says nothing about filter execution. Physical seek, pruning and cache telemetry remain internal to RTDB.
JoinWork reports admitted left and right rows examined within the existing total and counts actual right probes, including misses.
For an unrestricted profiled read enable DEBUG on rtdb::operator::physical_read to observe one partial event per completed durable typed evaluation.
Multiple queries may share the same work.
Transfers count successful range and object payloads from the unit store to that evaluation's buffer pool view, including lower-tier reuse.
They exclude metadata heads and cannot establish remote or device bytes.
Decoded hits require the actual lease and identity checks.
Page decodes include speculative work, and lookahead_queued counts futures queued behind other pages even if never polled.
Zone-map page decisions, covering index sections and base candidates cover instrumented paths only.
Custody entries are included in index entries and measure the extra count evidence walk.
Never sum these fields as a cost, infer a cache miss from a transfer or attribute the entire batch to each query.
Canceled attempts and other evaluation paths can lack an event.
The optional replica flag describes the successful service route only when observed.
Live Changes reads each interest under the scope of its own admitted chain, including after renewal.
A read of an archive and a sealed range use the request's scope and re-confirm it with the hold before delivering.
An indexed sealed range runs a registry window through `rtdb_typed::interest::indexed_change_window`, shared by the durable reader and `MemoryDatabase::sealed_indexed_changes`.
At each complete cut it opens the scoped, erasure-masked membership ranges with the same resolver as indexed reads and live interest registration.
It compares the ordered admitted member stream of every selector and deduplicates the captured row destinations for projection.
The probe covers at most 64 further complete positions under the request's read admission.
An explicit valid window stays fixed and the default valid instant follows the exact cut's system time.
An indexed page affirms its registry frontier at the last complete cut covered by the row page, even if no rows were selected.
The first changed registry observation closes the old window before any rows from that commit are projected.
The terminal frame carries the covered prefix, the new registry pin and that position's Exact seal.
The client reopens from that position under the new registry, and can supply its digest to check that the new admission still matches the pin.
The capability is `typed.indexed-sealed-changes`.
A sealed history is opened after checking that Home retains the complete history.



An incomplete certified history refuses with `rtdb/basis-unretained`.
A follower reads under the original caller's scope at its own admitted cut.
Filtering preserves the existing wire shapes and cut evidence.

The typed reader executes through `rtdb_typed::read::answer` over one pinned section source.
The session admits the durable cut and supplies row and section access.
The typed engine owns query planning, scoring, and continuations.
Rows, counts, and row aggregates whose predicate requires a unit seek the member unit index and hydrate only the named row keys.
This plan also supplies the erasure dependencies of a recorded answer, including in a batch with a broader query of the same table.
The `rtdb.held` unit index routes the hold and attached generation postings with the copy at the source row's owner.
A held-unit read selects by the hold's own unit.
A scoped reader must have the hold ID in its admitted read labels.
The placement of the copy determines routing.
R42 and R66 answer records bind the stored attachments so a closure of any attachment invalidates an answer that used the copy.
Answer handles issued under the earlier attachment and visibility rules require a fresh read.

`rtdb-typed-memory` supplies in-memory row histories and signed sections through the section source defined by `rtdb-typed`.
Each retained table generation maintains an ordered unit-digest to row-key index alongside its histories.
A unit lookup seeks the digest range and resolves the erasure mask on the named rows at that cut.
It searches vectors exactly because it has no learned router.

The Data capability `typed.vector-closed-distance` guarantees an inclusive numeric cosine ceiling for vector and fused reads.
At a ceiling of `-0.0`, a distance of `+0.0` qualifies even though the float keys sort separately.
The [adapter](../../rust/crates/adapter-server/src/data/service.rs) forwards required features to the serving peer, so discovery at ingress cannot admit a peer that silently drops this hit.

The typed change feed uses the same predecessor-image fold and interest projection in hosted and embedded reads.
The adapter advertises `typed.change-projection` for `Selection.columns` and `ChangeImages` on Changes.
The Arrow encoder borrows the interned images and walks only the declared fields of that stream, without cloning schema defaults.
The decoder concatenates streams in encounter order within each table and binds each page-relative index to the requested image shape, place and id.
The owned group decoder counts references within that table, refuses unused images and transfers the decoded row on its last validated use.
Earlier references still need independent owned copies.
The untyped decoder hands those same distinct images to its caller, which owns reference validation and conversion.
Full images retain sparse null semantics and stay separate from projections even when every column was requested.
A hosted scan carries its table and scope's union of filter and requested fields through stored cell decoding.
The decoder skips unrelated virtual defaults and reserves selected backfills against the scan's memory budget before copying them.
An older image reads a selected backfill, while a sparse cell written after the column was added remains null.
Typed reads, guards, indexes, this feed, SQL and XTQL read a backfill.
The `rtdb.v1` feed shows it too, by the definition at the cut that its page reaches (`ChangeSource::show_backfills`).
That feed has no schema event, so a follower reads the table again after a definition that adds a column with a backfill.
[How SQL reads it](sql-backfill-proposal.md) says where the definitions come from and what a filter costs.
A full scan still reads every declared field and retained history can be wider than the decoded images.
While building a hosted page, interests on one admitted touch share each projected slice by original image identity and exact demand.
The cache lives only for that touch and each interest still matches the original images independently.

`typed.change-transition` adds optional `RowEvent.transition` on Changes and the corresponding `ReceiptedChange.transition` in memory.
A present transition binds one ordinary point edit to the normalized selection including table, filter, places, families, projection and valid selector, the database and writer position, receipt key, interest, address and exact selected images.
Embedded delivery uses interest zero and the big-endian ordinal.
The native [binding](../../rust/crates/typed/src/changes/transition.rs) streams ordered cells into a digest without copying the payload.
The digest detects swapped references within an authenticated delivery, including a different prior at the same address.
The writer seal covers its cut and does not sign this per-reader projection.
Consumers compare against their actual registration and authenticated route, require ordered whole coverage from their own cursor and independently enforce custody and release.
The adapter decoder checks structural shape and callers use `InterestChange::check_transition` against their selection and group.
A consumer that needs the independently opened writer row, including its sparse representation or local origin, must still establish those facts.

The [hosted range reader](../../rust/crates/database/src/feeds/adapter_changes.rs) uses retained history at the admitted floor and the immediately older edit at this address.
Both point and range feeds open [retained versions](../../rust/crates/fold-persisted/src/persisted/read_set/feed.rs) even at head, including closed files and cold runs under the same read admission.
The head-only file set can omit an overwritten predecessor or the last put naming a deleted key.
A point tombstone ends earlier coverage.
The [embedded reader](../../rust/crates/typed-memory/src/memory.rs) keeps the replaced image at write time and checks the retained mask again at selection.
Both require visibility over the table under the effective admission and inspect the original images for custody and lifetime before using the projected result.
Restricted row-label access gets no transition even for an apparent insertion, since revealing which receipts were redacted would disclose private history.
At a complete ordinary put, `matched = 0` means no match immediately before the edit in this selection only.
A genuine insertion and a predicate entry can both have this result.
An update, predicate exit or deletion with a selected predecessor binds one prior.
A text corpus selection includes nonwinning documents before the output predicate.
Neither a split commit nor its resumed suffix, coalescing, a repair, a masked slice, an expiring or unit-bearing image, a valid-time table or an ambiguous image encoding establishes this evidence.
Sharing equates different NaN payloads, so selected images containing NaNs at any depth get no evidence. Signed zeros stay distinct.
A missing transition leaves the previous match unknown even for a full image.
Refuse advancement or obtain a new baseline when maintenance depends on that distinction.

### Retained history work for Changes

One [feed reader](../../rust/crates/fold-persisted/src/persisted/read_set/feed.rs) owns a single captured table and admission for the duration of one keyed or range request.
Keyed receipts supply distinct IIDs directly. A union of exact typed byte addresses also goes straight to history when placement determines every IID.
Other intervals nominate readable puts using identity and mask columns. The reader intersects IID bounds with the certified owner cells and merges overlapping byte and IID intervals separately.
It uses the live binary directory for small unions and may reject a persisted page only when all its leaves rule the keys out.
Unknown bounds keep the candidate. A larger live union or unavailable directory can require walking the segment.
Up to eight selected IIDs use indexed live probes and can exclude files with existing negative point evidence.
Only a singleton learns new point evidence.

The reader reopens the captured catalog leaf for flushed tables and resolves the matching cold successors once, including inherited caps.
Both passes use the same snapshot and cold descriptors. The request reserves scratch for the descriptor bodies, object names and page patches before retaining selected runs.
Nomination and payload can each visit a file.
The payload walk routes the distinct IIDs together, including pages without put keys that can hold deletes or masks.
Each nominated put must be accounted for at its original address. This consistency check cannot establish coverage of a missing source.
Unavailable required files, missing table or routing metadata for retained files, mismatched manifests, contradictory addresses and exhausted admission abort the request.

A selection of exact places on a single-owner history reads the owner's signed postings first.
Every put and delete of a typed row signs a keyed route with its place digest and storage IID, so the postings name each row of the place changed in the window.
The reader opens only those histories, and a page costs the changed rows and their retained versions instead of every row the places hold.
An erase names its rows itself, and it can take their postings along, so the reader also opens each row that an erase after the cursor named.
When every interest of a place pins row ids by a conjunct of its filter, the page still walks the place's postings in the window, but opens only the pinned histories and ends only by their receipts.
When every interest of a place tests the row id in another way, such as a prefix, the reader looks up the key of each named row in the versions that stand of it, and leaves out a row that no filter can select.
The ids and the filters come from the interest index, so one interest that does not test the id restores every changed row of the place, and so do more than 64 interests that do not all pin ids.
The request still names the whole place, because an unnamed erase takes its receipt from the range: a cursor stopped inside a commit stays valid when a registration changes which rows are pinned.
A positioned page takes its end from the same postings, so changes to other places or tables neither shorten it nor make the server project the window again.
Without exact places the slots still name their table, and only the requested table's slots count.
A restore or floor raise above the cursor, an inherited fork prefix, a placed history or a head without the address schema has no postings for the window, and no posting namespace covers families and whole tables.
There the reader finds the changed rows by the headers in the window, and leaves closed each file whose last commit lies before it.
A page reads its whole ranges only when it tells of an erase whose row shows no key any more, because that erase ends the range and sends every surviving row again.
Work counters report these reads as `signed`, `changed` and `range`.

A narrow walk requests predicate and delivery fields plus identity, place, units, expiry, written basis, mask inputs and visibility columns from all retained definitions.
The reader limits owned values again on borrowed live and persisted rows. It probes applicable masks before copying a put payload.
Physical pages can still be wider. A full obligation in the same scan requires full readable puts.
The database applies historical visibility and valid-time slicing and projects the ordinary edit once.
Each original range keeps its own ledger erase, repair images and receipt identities, with the same latest erasure for a shared key.
A new page, scope, placement or request starts again. No change receipt replaces independent exact-cut writer confirmation.

For unrestricted debug observations only, [DatabaseFiles](../../rust/crates/database/src/read_files.rs) records completion, refusal and cancellation under `rtdb::operator::physical_read`.
The pool view counts live directory and header bytes examined, routed files, visited pages, decoded Arrow bytes including cache hits, and transfers seen through the view.
Selected row visits precede decode admission. Separate identity and history byte estimates count owned events before clipping and masking, including mask probes and encoded admission.
Unmeasurable events have a separate count. Retained history charges cover the result, keys and entries. Discarded history charges include abandoned partial reads.
The adapter funds receipt and slice scratch separately from retained touches, including repair and predecessor copies, and returns partial charges on failure or cancellation.
These estimates overlap. They exclude later writer queries, retries, rebaselines and release and do not measure total device traffic, peak memory or latency.

An ordinary hosted delete carries the last predecessor image of each replaced valid-time slice admitted by the reader and selection (R113).
The hosted range and keyed paths use the retained history already loaded for the receipt, so before-images require no additional row or file lookup.
A delete with a masked predecessor is an erased event that names its row, under marker admission and on both kinds of page.
The name comes from the row's history, so it is there before and after the purge of the images.
A put that leaves the selection over a masked image is told in the same way, unless the filter excludes the row by its identifier.
Two cases still give `RowEvent.erased_address`: an erased put on a positioned page, and any event of which only the signed address is left.
An `erased` event ends the row over all valid time, so it is right only where the marker of the erase is still to come and puts the other slices again.
An image that an erase took at or before the version of a put or a delete therefore counts as no image that it replaced: the delete stays a plain delete.
Between such an event and the marker, a follower of a table with valid time can lack a slice that the row still holds.
Embedded range and keyed lane readers apply this same predecessor projection and preserve the original ordinal after family masking and purge.
`RowEvent.replaced` says what a put did to the images before it, and zero says that nothing is stated.
[`PutOrigin`](../../rust/crates/typed/src/changes/replaced.rs) names what made the put and `replaced` turns it into the statement, so no source of a put can read as an insertion by default.
The hosted feed sets the origin where it makes the touch; the embedded feed derives it from the commit, since a snapshot does not store it.
A label-restricted reader always gets zero.
The Data API advertises `typed.delete-before-image`, `typed.delete-names-erased-row` and `typed.put-names-erased-row` through `Capabilities.features` and uses `RowEvent.before` and `RowEvent.erased` on Changes.
After a cell handoff or merge, the receiving fold supplies the former owner's carried predecessor at the original delete receipt.
The placement trail and retained writer addresses authenticate that history, and R18 uses the global definition at the recorded predecessor version.

## The masking mark

The shared erase-ledger reader bounds each admission by the masking mark it observed for that ledger.
Plain and ranked typed head reads use the same mask and floor admission as bounded typed reads.
Head reads first confirm the writer, and bounded follower reads still wait for their selected cut.
The typed plaintext delivery path requires the admission value before it can capture any rows.
The mark commits the mask prefix even when storage already lists a later prepared entry.
The mark counts the entries through it, and the retirement head the retired ones. If the listing lacks any of the others, admission refuses.
The count costs no request: the mark and the retirement head are read anyway, and no entry is opened for it.
The writer opens the mark at no position before it writes a ledger's first entry, so a ledger with entries and no mark means a lost mark, and admission refuses `rtdb.erasure/masking-mark-missing`.
The disposal of an ended database closes its mark for good. A closed mark can be neither raised nor opened, and it outlives the database.
A new database, a fork before the first erase and a writer that stopped before its first mark have either no entries or an open mark, so they are admitted.
Concurrent refreshes of the same ledger can only advance the cached prefix.

## Where an answer comes from

A commit or a refusal carries the writer's seal of its own batch.
An answer that is not a commit carries a signed cut, which tells the caller which database, which cut and which writer it comes from.
`rtdb.data.v1.SignedCut` is the writer's certified segment genesis and its seal of a committed tip at or past the answer's cut.
`rtdb_adapter_api::evidence::cut` checks it on the caller's `ReplyVerifier`, without asking a node.

| Answer | Asked by | Carries |
| --- | --- | --- |
| Ordinary read, including a receipt lookup | `ReadRequest.signed_cut` | `ReadPage.signed_cut` |
| Pending erase status | always | `ErasePending.evidence`: cut, signed cut, pool statement |
| Status of an erase that can not be proved | always | `EraseUnproven.evidence`: cut, signed cut, pool statement of its own kind |
| Pin register | always | `ReadPinRegisterReply.evidence`: cut, signed cut, pool statement |
| Named generations | always | the frame at the cut under its Exact seal, and the pool statement in `seal` |

A signed cut proves that a writer the cell certified for this database signed that its log was committed at or past the cut.
While the writer's segment holds no batch, the genesis alone answers `CutStanding::Opened`, which names the writer but not a commit.
A pool statement is a COSE signature by the pool signer over the kind of answer, the cell, the pool, what was asked, and the whole answer with its cut.
It holds one node to its words.

Neither signature proves these, which stay the serving node's word:

- that the contents are the database's true contents at the cut;
- that nothing was left out;
- that the cut is the newest one;
- the cut's time, which only the Exact evidence of `require_cut_evidence` signs.

RTDB's roots commit to encoded runs and levels, not to the current rows of a table, so no short proof opens a row against them and none shows that a row is absent.
A signature over the returned rows would repeat the node's word at the price of one signature per page.
Nothing shows a caller that a returned row was committed.
A read that sets `require_audit_proof` is refused as unsupported with the feature `data.audited-read`, because no commit binds the rows that it writes ([what an audited read must prove](read-audit-proposal.md)).

The cost is one writer signature per committed head, not per read.
A serving node keeps the last signed tip and hands it to every answer at or below it, and concurrent askers of a newer head wait for one signature.
Obtaining it takes one turn of the writer's mailbox and no keeper round trip, because the head an ordinary read is answered at was already confirmed.
A follower's read carries the tip that came with its read index, so it adds no request either.
The reply grows by the genesis, about one to two kilobytes, and a seal of about two hundred bytes.
A caller that names the segment it holds in `SignedCutRequest.held_segment` receives the seal alone and verifies one signature.
A read that does not ask pays nothing.
A bounded follower read and a speculative read carry none, because no writer took part in the first and no writer committed the second.
A pool statement costs one signature per answer, on verbs that are not on a hot path.
It is empty for a caller admitted without a capability and in a pool that has no signer.

## Bounded physical planning

`rtdb_typed::planning` unifies bounded physical strategy selection across scans (`plan_scan`, `scan_receipt_from_choice`), joins (`plan_join_strategy`, `plan_join_access`, `plan_probe_access`, `plan_join_order`), grouping (`plan_group`, delegating seek legality to `resumable::plan_group_seek_with_receipt`), and ranking (`plan_rank`).
Every entry point derives legal physical candidates strictly from admitted `rtdb_typed::algebra::Properties`, disclosure, order, exactness, staging, and memory bounds before costing any alternative.
Committed statistics (`RelationStats`) steer multiway join ordering only when all participating inputs are unrestricted, public, clear, non-erasable, non-expiring, and free of staged or stale overlays; otherwise planning falls back deterministically to static widening and declaration order with total-order tie-breaking.
Every decision returns a `PlanChoice<T>` pairing the typed execution plan with a bounded closed-vocabulary `PlanReceipt` (chosen strategy, selection basis, and up to `MAX_REJECTED_ALTERNATIVES` rejected alternatives).
`PlanReceipt::sanitize_for_scope` strips all data-dependent rejection reasons and downgrades data-derived selection bases on protected, erasable, expiring, or guard-scoped reads, and `ReadReport::refused` clears `QueryWork::plan` on refused reads.
Callers can finish a validated `JoinOrderDecision::Static` before dispatch, with no statistics or read authority.
Competing alternatives still require source admission, including reader scope for materialized counts.
Only an explicitly snapshot-less read uses `plan_without_snapshot`, with committed table statistics unavailable.
`rtdb_database::feeds::plan_join_order_at` runs the same `rtdb_typed::planning::plan_join_order_from_source` over the durable statistics of one captured head.
Disclosure and reader-scope checks precede historical cut staleness, active pre-compaction erasure masks fail closed on snapshot statistics, and untrusted `Materialized` counts require unrestricted authority and strict cardinality invariants.
No RPC asks for a join order: planning belongs to the engine that runs the query, and a caller sees it only as the `PlanReceipt` in the work of its own read.
A caller that waits for a staged index repeats a `Describe` query of `Read`, whose answer tells the coverage of each stage.

`rtdb_typed::planning::plan_join_strategy` compares search costs over the exact lengths and order of two admitted key vectors: direct comparison (`Nested`), binary search of an ordered right vector (`Seek`), one cursor while ordered left keys ascend (`Merge`), or sorting the right ordinals when the workspace fits (`Sorted`).
These are planning units only, and emission costs up to left times right pairs for every strategy.
No strategy enters a cursor, so every resumed window chooses again from its own inputs.

### Operator state

Operators charge the state they hold to one `rtdb_typed::read::Admission` before they allocate it.
A native read passes its own budget, and a caller that runs passive operators over rows it already admitted passes one `rtdb_typed::workspace::Workspace` or hierarchical `rtdb_typed::workspace::Account` to every operator of the request.
`Account` issues owned RAII `Hold` leases that release charged bytes exactly once on completion, refusal, retry or async cancellation, and `RetainedBudget` bounds standing state (retained continuation pages, maintained views) under `RetainedEntry` leases outside any single request future.
`Admission::headroom` exposes remaining admitted headroom without consulting undisclosed rows so adaptive operators can size windows safely.
`AggregateFold`, `AggregateMerger` and `JoinReduction` charge each new group's key, map entry, accumulators and finished answer, and each extremum and floating sum as it grows.
`JoinReduction::window` also charges its matching scratch and returns it when the window is folded.
`RankedWindow` charges before copying and transfers an evicted hit's key charge to the first exclusion.
The heap holds at most the page and one incoming copy, with one additional excluded key.
An oversized image or a losing tail needs only the key charge.
Finalization pays the actual cursor after applying the work cut and side charges.
A terminal image that exactly fills the budget fits, while the same image followed by a later hit can require `LimitExceeded(PageBytes)`.
A fused page charges the copies it takes of its components, which stay held as its inputs.
A row page charges the cursor keys it selects by and its projected copy of each row, and returns the keys of the rows it does not answer.
A row counts as `Row::held_bytes`, the memory it occupies, and never as the smaller measure of its submit envelope.
A typed read's fetched rows and its operator state are held at once, so `rtdb_catalog::pressure::Admission::typed_read` adds them.
A fetched row moves into the answer uncharged when it is shown once, and each further valid-time slice charges its copy.
A refused charge is `ResourceExhausted`, distinct from the declared group bound and from logical work, and work inside the read may answer it with a cheaper plan.
At the end of the read `rtdb_budget::memory::end_of_read` turns it into `rtdb/read-over-memory`, a lasting `LimitExceeded`, if the read alone needs more than its budget ever gives.
Each hosted typed read holds its bytes in a scope of its own (`MemoryBudget::scope_of_read`), so its need is the sum of what it holds and not the size of the last reservation.
Only an unrestricted typed read is told the two sizes, since decoded sections also hold entries that a scoped reader may not see.
An opening and maintenance keep the retryable refusal, and so does a write that finds the memory of its node full.
A write whose own reads and staged rows are above the limit of unpublished bytes ends with the same code through `end_of_write`, between its decision and its append (`WriterCore::answer_decided`).
No receipt records that refusal, because the limit is a setting of the node.
A replay at ordering uses an account that never refuses: its inputs are already held, and its verdict may not depend on capacity.

### Several relationships

`rtdb_typed::query::join_chain` composes equality joins over one base relation.
`order` and `order_dag_with_barriers` choose the deterministic static order (relationships that drop tuples first, then unique left lookups, fan-outs as late as dependents and barriers allow), and `planning::plan_join_order` may cost-reorder independent safe relationships only when all inputs are public clear atemporal unstaged tables with fresh cut-exact statistics.
A caller holds at most one window of 1024 `Tuples` per relationship, charged to the request's account before it is copied or its fields are renamed, and folds the last relationship through `JoinReduction` without holding its pairs.

`rtdb_typed::query::tuple_predicate` tests the composed tuple after matching under SQL's three-valued logic: a comparison with null is unknown, only a true predicate keeps the tuple, and `IsNull` asks for a null.
It differs from a condition on a relation's own read, which only removes partners, so under a left join the two answer differently.
`join_chain::stages_for_steps` (shared by fresh physical orders, partitioned windows, and declared-order `MaintainedRelation`) stages safe leading conjuncts as soon as every relation they name is composed and strictly after any join step with a fallible left key or ON predicate.
Starting at the first fallible conjunct, that conjunct and every subsequent conjunct wait at the final surviving-tuple stage in declared left-to-right order so errors, short-circuiting, left null extensions, and ON versus post-join semantics never depend on physical order.
When driven directly outside `JoinTraversal`, `JoinReduction::matching` tests the final stage on the last relationship's surviving pairs before a group is admitted or charged; under `JoinTraversal`, the traversal evaluates `on_predicate` and the final staged predicate once before invoking `JoinConsumer` and rejects duplicate predicates on `JoinReduction`.
An ungrouped join is the reduction by its output columns with one count, which is the bag of joined rows.
`group_page::order_groups` pages either form, and every page folds the join again at the same cut.

`rtdb_typed::planning::probe_access` chooses how a caller reads the right runs of probes that a batched right window did not settle.
`rtdb_typed::planning::adaptive_right_window` sizes a right-side batch or run page from remaining disclosed headroom and observed disclosed row width in the request, always admitting at least one row so wide tables shrink windows instead of failing at a rigid 1,024-row batch while an individually oversized row still refuses `ResourceExhausted`.
A batched window settles each probe strictly below its last key, so a hot key truncates it.
An unsettled probe starts a new batched window over the unsettled probes from the least of them in key order, so windows advance in key order whatever the left order and each settles its least probe or proves it hot; a hot probe then reads its run; this happens unless a batch from that probe already settled nothing, which proves its run alone fills a window, or fewer than two probes or two pairs of room remain; then it reads the probe's own run pages.
After `m` consecutive batches that each settled nothing, the next batch waits for `2^m - 1` runs.
One hot key therefore costs one batch, its run and one batch for the rest of the window, instead of one read per later probe, and a window of only hot keys adds at most `log2(probes) + 1` batches beyond its runs.
The choice uses only this request's admitted reads.
It consults no statistic, so an absent or stale estimate cannot steer it and a scoped reader learns nothing its reads did not return.
Every access returns a probe's run in right index order, so pairs, their order, positions, refusals and the probes the read set covers are unchanged.
All keys may coincide, so preserve every right ordinal in its original left slot and apply the logical cursor in that order even after changing build direction.

`rtdb_typed::query::join_traversal::JoinTraversal` consolidates the passive bounded DFS traversal across both grouped aggregates (`JoinReduction`) and partitioned windows (`WindowConsumer` / `PartitionWindow`).
Each intermediate level holds at most one `SIDE_LIMIT`-bounded `Tuples` window under its own `HoldAdmission`, anchors mid-run splits to at most one page of replay, and drops batch holds before descending.
The terminal relationship streams surviving `(left, right)` pairs directly into the `JoinConsumer` without materializing extended tuples, validating parent and emission order fail-closed on open and evaluating ON predicates before matching and the final staged predicate once after matching.

### One read that joins several tables

`ReadRequest.join` (`typed.join`) asks one join in the place of the queries, and `ReadPage.join` answers it.
`rtdb_typed::query::join_read` holds the question and the one operator that answers it, and a host gives it the pages of one table at a time through `JoinPages`.
The hosted read gives them from `read_typed_at` with one head, one cut, one scope and the report of the read. The embedded database gives them from its own read while it holds the database.
Admission, labels, masks and epochs are therefore those of a read of each table, and the operator adds no way around them.

The join runs inside the fence of the read. The page takes its erasure evidence after the last table was read, so it covers every table of the join.
The base passes in pages of 1024 rows, and each other relation is a `MaterializedRight`. All of it draws on one account, and a hosted join also pays for it out of the read memory of the node.
A join does not name a query, so a head read that carries one does not count as an opening.
It is refused `InvalidRequest` beside a query, `record_answers`, `report_work` or `max_page_bytes`, and where it is not `unwitnessed`. A speculative read refuses it.

### Maintained relational delta execution

An owner can clone passive `DeltaJoin` and `Groups` state to stage a fallible batch with other operators. This copies all retained state. Discarding the candidate also discards its pending changes and any hold. The owner swaps in the candidate only after every operator and output conversion succeeds. `Groups::published_group_checked` selects a published group by key under the same whole-answer hold as `live_groups_checked`.

`rtdb_typed::maintained::relational::MaintainedRelation` composes up to seven `DeltaJoin` steps over componentwise `JoinKey` (1 to 8 plain or computed `ScalarExpr` left keys, `Standard` or `NullSafe` equality, optional `require_present` outer-flattening guard), staged `TuplePredicate` (including 3-valued `TuplePredicate::Expr`) filters, computed `group_by` dimensions and exact `Groups` accumulators (counts, exact integer/floating `LinearSum`, exact signed 256-bit uniform-scale decimal sums with retractions, and relation-order extrema).
`rtdb_typed::maintained::relational::MaintainedTree` composes `MaintainedRelation` nodes with nested `IntermediateSpec::Query` (including `counted` Z-set multiplicity expansion and constant `extend` fields) and `IntermediateSpec::UnionAll` inputs across bounded depth and branch limits, propagating initial empty-global groups at construction and leaf Z-set batches bottom-up per commit.
Both sides of every join step stay indexed by join key so reverse lookups from child relations and newly arriving keys match in logarithmic time without rescanning untouched relations.
`DeltaJoin` tracks unkeyed (null-key) rows per side so invalid retractions refuse `InvalidMultiplicity` without emitting deltas, and `DeltaJoin::apply_batch` consolidates per-side deltas before applying left changes ahead of right changes so `ΔL ⋈ ΔR` fires exactly once.
`MaintainedRelation::snapshot_groups` / `MaintainedTree::snapshot_groups` and `page` serve the live groups through `group_page::order_groups` so incremental output matches fresh snapshot folding at every cut.
Exceeding `group_limit`, intermediate `max_rows`, `max_bytes`, fanout, scalar or arithmetic bounds refuses atomically and poisons the instance so callers discard and rebaseline cleanly.
`apply_batch` answers a `BatchAnswer`, whose cases say whether readers may read (`Applied`, `Restored`), have to wait for a later batch (`Held`), or need a new instance (`Failed`).

### Maintained exact ranked state and bounded joined partner repair

An admitted [typed query](../../rust/crates/typed/src/query.rs) supplies the probe, physical index and entire predicate for each ranked role.
Use `narrow_vector` at the f64 boundary and `checked_within` for the closed cosine distance.
The snapshot and maintained rankers exclude zero norm after f32 rounding and compare distances numerically, including equality at either signed zero.
In fusion every ceiling applies to every candidate of that physical table, even a text-only hit.
The fused ordering prefix is descending score then ascending table, place and ID.
Only snapshots need the additional valid-slice tie breaker.

[`VectorLegSpec::from_query`, `TextLegSpec::from_query` and `SpatialLegSpec::from_query`](../../rust/crates/typed/src/maintained/ranked_state.rs) consume committed first pages with the corresponding installed column and dimensions or analyzer.
The enclosing specification supplies the visible projection, window, lookahead and any partner.
The held-cut reader still checks the declaration, including spatial partition prefixes, and supplies eligible index and corpus metadata.
An unspecified or approximate vector mode cannot seed an exact watch, except that an explicit recall of one requires exact execution.
Staging, continuation, indexed membership, temporal selection, dynamic text patterns and unsupported compositions require separate evaluation.
A maintenance refusal does not invalidate a legal snapshot.

Seed and refill ask the snapshot operator for indexed pages.
Each leg fixes its own fetch projection and page size across the walk and returns the original continuation to that operator at the same cut.
A refill starts from the beginning with a new session.
The reader owns the observation footprint and passes only rows with origins and scores, resume position and metadata as `RankedSeedPage`, plus any vector report.
The session never synthesizes a public cursor from retained rows.
A client needing a continuation must get it from the admitted snapshot operation.

[`RankedStateSpec::requirements`](../../rust/crates/typed/src/maintained/ranked_state.rs) derives one change interest per physical table and separate ranked and partner payloads for indexed reads.
The caller must admit the required scope before opening the feed or reading a page.
Repeated roles must agree on places, families and valid time.
Their filters combine by disjunction, and a text leg requires the whole admitted corpus before hit filtering.
Both snapshot and maintained matching require a stored string, even when a negation matches the empty string.
A missing or null text column contributes a zero-length document to corpus statistics.
Spatial and vector interests retain their row predicates.
A partner interest includes matching keys beyond those probed by the seed.
Seed and refill use the same ranked fetch columns, including every scoring and filter input of repeated legs on that table.
An indexed partner probe adds the resident key restriction and uses the partner fetch columns.
`JoinedPartnerSpec.left_key_columns` binds each physical ranked table once, allowing different field names on different tables.
The admitting caller checks the common logical codec, authority and installed order.
`JoinKeyColumn::Utf8Id` names an identity whose bytes are text, while `Id` retains opaque native equality.
For example, a product's text seller key probes the seller ID with `Filter::In` on `Column::Id` and exact `Value::Id` bytes.
In the reverse direction, a text identity probes a declared text field with `Value::Utf8`.
No normalization, parsing or conversion of references or binary cells participates.
A missing or null field has no match and retains its left ordinal.
`NullableField` also fetches the caller's presence column so the caller can distinguish explicit nulls from missing values when a scalar null is absent from a row batch.
An unrepresentable key returns `InvalidJoinKey` and requires independent evaluation.
The same physical keys drive seeding, guard membership, live repair and a fresh refill at the new held cut.
Complete fused legs can hold rows past their fixed depth.
Only the ranked window supplies keys, so a promoted lookahead row can require a refill even if its left image was already resident.
Change images cover the union of both roles, so a full right row can widen a self-join feed without widening another source.
`JoinedPartnerSpec.project` is the partner's output: inner and left pairs keep and return it, and `All` keeps the whole row.
Every mode fetches the filter, join and order fields beside it, because admission and repair read them, and the index keeps keys and keysets apart from the payload.
Semi and anti joins store markers with their index keys.
A seed or a repaired change stores only the projected copy of a partner row, and charges that copy.
A projection naming a column the partner lacks fails the describe check with `IndexVersionChanged`, and a fetch omitting an admitted filter or order column is refused by the caller's answer admission, so a narrow partner refuses rather than misses.
After scoring, ranked payloads retain output, fused vector ceilings and hidden left keys.
During seed and refill the first occurrence of a repeated table row also keeps the fetched fields missing from that retained image.
The seed moves these fields out of the page, charges the full image once and reserves overlapping map slots before ingestion.
Every other occurrence, including a zero-weight leg, must agree on all fetched cells and origin or the seed clears with `FusedRankShift`.
A self-join fetches both equality inputs in both roles and compares the origin and intersection of their fetched fields before retaining even a partner marker.
This agreement covers returned rows in the common fetch projection and assumes an admitted held-cut source for omitted identities and columns outside it.
The setup grant covers physical bindings and per-leg key projections, while the seed and repair grants cover transient key copies and the comparison index.
A refused grant or cancellation discards the session, including comparison fields and pending partner pages.
The seed drops its comparison fields before building live state.
Same-table legs share one `Arc<RankedEntry<Row>>` per `(table, id, place)` with pointer-deduplicated byte accounting.
Complete snapshots strip private fields, while a guard-only left intermediate keeps the key for the caller's right probe.
The ranked projection separately records whether origin participates in the answer fingerprint (`include_origin`), and whether the snapshot of a text watch and its fingerprint hold the corpus statistics (`include_statistics`).
One function builds the snapshot and what the fingerprint reads, and `ranked_answer/layout.rs` writes every field of it.
`MaintainedRankedJoinState` maintains a bounded partner index keyed by `(join_key, right_keyset)` and `(id, place)` for complete untruncated left rankings across `Inner`, `Left`, `Semi`, and `Anti` modes (`Semi`/`Anti` store zero-payload markers), distinguishing proven quiet mutations, in-place local partner repair, bounded refill on uncached left join keys (`RefillReason::PartnerKeyUncached`), mandatory rebaseline (`PartnerMutation`, `MissingPriorImage`, `MemoryBound`, `IndexVersionChanged`), and honest guard-only fallback when partner fanout or pagination bounds are exceeded.

### Disaggregated stateless analytical readers

`rtdb_database::read_capture::StatelessAnalyticalReader` is a Passive Object that pins an exact retained `Cut`, an isolated analytical `MemoryBudget`, an isolated `DatabaseFiles` view (`DatabaseFiles::isolated_for_analytics`, sharing the sealed `UnitStore` + `rtdb-read-tiers` backing store under its own `BufferPool` cache budget), an explicit `ScopeFilter`, and the head's live `erase_mask_digest`.
`rtdb_database::serving::ServingRole` seals the distinction between `ReadWrite` and `StatelessAnalytical` handles so stateless analytical readers hold no writer tenure or Logkeeper write seat and refuse writes with a typed refusal `Anomaly`.
`rtdb_session::analytical` owns validated `IidRange` uniform keyspace partitioning, the disjoint `PartitionSliceSpec`, and the narrow `StatelessAnalyticalPort` trait that lets `StatelessAnalytical` nodes authorize and open any pool database on demand through `CutViews::open_at_basis` and `Node::admit_analytical_statement` without pre-attached writer catalogs.
`rtdb_cell::analytical_pool` holds the Monitor Object `AnalyticalReaderDirectory` (publishing atomic `AnalyticalPoolSnapshot` endpoint views ranked by headroom-weighted rendezvous hashing and synced from live `MemberRole::AnalyticalReader` entries in `PoolView`, never from read followers), and `rtdb_cell::cut_views` holds the Passive Object `CutViews`, the node's one opener of cut views: `open_cut_view` takes a `HeadSelector` (`Latest`, `Recorded`, `Sealed`, `Ended`) and opens a read-only seat from shared storage without acquiring a writer seat or a follower replica, for analytical statements, typed reads on a reader, sealed changes, the owner feed archive, row deadline reads and dormant family members alike.
A cut view (`spec/read.allium` `CutView`) is a fixed cut over a read-only seat replayed once at open: it runs no task, holds no history pin, and counts against the opener's `views-full` bound until dropped.
Its admission reads the floor in force from the head register the seat was opened at, after the seat's replay, and refuses `cut-retired` below it.
Every seat opened at a head, whether it writes, follows or only reads, keeps that register for its floor reads; a database opened at none refuses `rtdb/floor-unread` rather than admitting every cut.
For base-scan IID-partitionable plans (`Relation::supports_iid_scan_confinement`), `QueryContext::scan_iid_range` pushes each slice's inclusive `IidRange` directly into `PartitionRead::confined` (intersected with any shard share), pruning disjoint trie files, live leaves, and rows before scan resolution.
Every other plan is read in one slice, because two runs of it can give their rows in two orders.
`ReadSettings::default_valid_time` propagates an optional statement default valid-time `AS OF` timestamp (such as Flight SQL's `x-rtdb-valid-at` header) into `ScanBasis::default_valid_time`, governing `TemporalFilter::Default` without overriding explicit `FOR VALID_TIME` clauses or `CURRENT_TIMESTAMP`.
`ReadSettings::default_valid_time_range` propagates an optional half-open valid-time window `[from, to)` (such as Flight SQL's `x-rtdb-valid-from` / `x-rtdb-valid-to` headers, mutually exclusive with `default_valid_time`) into `ScanBasis::default_valid_time_range`, governing `TemporalFilter::Default` scans without rewriting SQL text or overriding explicit `FOR VALID_TIME` clauses.
`ScopeFilter::narrow_to_read_labels`, `StatelessAnalyticalReader::with_narrowed_reader_scope`, and `QueryAdmission::with_narrowed_reader_scope` enforce fail-closed read-scope narrowing (such as Flight SQL's `x-rtdb-member-scope` header), intersecting into a covered subset of the caller's admitted `ScopeFilter` and refusing any uncovered label or widening attempt with `ForbiddenKind::OutOfScope` (`PermissionDenied`).

## Borrowed binary row pages

`MemoryRead::aligned_page` and `aligned_read_page` borrow the admitted read and the caller's builder for the same lifetime.
`AlignedBinaryPage` indexes the read's witness slots by query ordinal and borrows the exact `TypedAnswer` and column.
The frame copies each selected id, binary cell, place and local position once in answer order.
The builder retains its allocation for reuse after the last view expires.
Dropping a suspended consumer releases its borrows unless another view survives.
A separate transport lease must hold its own bytes and the caller must retain the ordinary context for delayed use.

`Event::stored_row` takes ownership of `read_row` after backfill and any requested write position.
Index images always stamp the representable position once, even when the ordinary read omits it.
`MemorySections::admit_row` checks expiry, masks and read scope on resolved winners before funding the returned slice.
`WitnessCustody.BinaryPage.selected_observation` compares the copy-first and selected projections with those decisions fixed.
A null admitted after a binary prefix refuses the whole frame, while an empty binary value keeps its position.

`DataService::read_with_report` acquires one scan permit and one request charge before `route_read` chooses local, relay or family service.
`read_replies` keeps them across each yield, including the final size refusal, until exhaustion or cancellation.
The private family driver keeps its own admission through its finished step.
The charge covers request expansion and overhead, independently of page limits and any shared allocation held through `MemoryReservation::backing`.
Two readers sharing one allocation still occupy two slots.
Cancelling one frees one slot and leaves the other reader's backing funded.
`WitnessCustody.Response` counts references to one allocation after other owners have dropped it.
A stalled stream can occupy capacity indefinitely without polling or drop.
Transport handoff still requires the live grant and authority, and stream exhaustion establishes neither receipt nor physical reclamation.

Two pages with identical returned rows can differ by one examined successor.
Only one may have a continuation and a dependency on that successor's unit and exact version.
Closing that unit distinguishes the two even though no frame byte changes.
Use the ordinary erasure evidence, including absence, and the original release gates.
The frame cannot recover the table, column, authority, cut, cursor or witness from its bytes.
`typed_read_page` still seals section cursors and attaches external witnesses on the wire path.

## Typed Arrow identity

The typed crate owns Arrow field construction, layout inference and cell opening for row and columnar submissions.
The adapter compares supplied field types with the declared types even for an empty answer.
A sparse struct omits nullable members, since Arrow cannot distinguish explicit null from omission there.
An application that needs both states must retain presence separately.
Only live parents expose child slots, and a live vector or point requires every component.

Typed Arrow submission, row opening and charging use the same live list and custody unit admission.
A missing unit cannot disappear through iteration.
A null list masks its child storage, while an empty live list contributes no items.
A staged, fused or count-contributor field uses Arrow validity for presence and a present encoded null for explicit null.
An extra stream following the first IPC terminator refuses the payload before its rows can be used.

### Ranked observations

Hosted `read_typed_at_mode_inner` calls `require_read_owner` before selecting fallback slots, including an empty or fully hidden selection.
Embedded `read_at` opens the retained basis and uses current erasure and incarnation evidence.
`answer_at` unions explicit places with admitted destinations from the places index or resolved membership.
`RankedAccess::scope` restricts structural labels before opening sections and leaves per-version labels for point admission.
`Sought` holds the sections of exactly the sought ranges of all admitted places, from one opening, and refuses an entry in them whose bounds in time cannot be read.
The operation has no second set of owners to synchronize and no empty success hook for ownership.
An empty text expression needs no posting range, but still goes through admission and cursor validation.
`Sought::at` binds each selected place to the same pinned `ReadSections::read` used for statistics and scoring.
A restricted window outside its selected place refuses even when no posting could prompt a point lookup.
A flat vector probe takes its place from the selection and a routed cell takes it from its generation scope.
`SignedRanks::sections` reads the sections of the one owner at the requested predecessor.
A guard on a recorded page in index order goes the same way: `RecordedAnswer::replays` calls `ordered_answer`, the code that served the page, at the assigned time.
A row without a live version then costs it no more than its index entries, and of a row in the page only the versions that stand are read (`ReadKey::Believed`).
The pin cannot be inferred from the first reply.
`file_sections` drops a damaged advertised prefix and derives the entire file from row groups or propagates failure.

`RTDB.Query.eval` in `Query/RankCutoff` starts at full positions, after signed resolution and scoring.
Ordered reads merge section keys, compare suffix in scan direction then place ascending, and retain every negative test through the first overflow.
A section work stop instead binds the examined key and all sought bounds.
Text uses descending score, vector ascending distance and spatial ascending score and cell, then ascending id and place.
Text and vector compare valid start before version and ordinal, spatial compares it last.
A posting with an unresolved origin cannot settle a tied position.
A byte exclusion inside the spatial work cut resumes at the last delivered hit, while a later exclusion leaves the work cursor intact.
A nonmatching document can change BM25 scores, so expired or unavailable epoch evidence requires the admitted corpus, including staged replacements.
The ordered witness does not replace text stability or epoch evidence, spatial settled ranges or vector router dependencies.
`RankedWindow::exclude` replaces a single position after a competitive rejection or worst-first eviction.
`Query.insert_window` models insertion into the sorted view of that heap.
An earlier insertion spends a slot and its own image bytes, so it cannot make a discarded suffix competitive again.
`Query.window_suffices` compares the retained positions with the entire sorted input for every final side charge and work cut.
`Query.heldHits` applies the predecessor check before the mask and gives the scorer the entire admitted corpus before cursor exclusion.
The owner list must come from the pinned selection, including empty windows.
A repaired file supplies its whole replacement or no opening.
For captured text and vector reads, `SectionPageCut::ranked_generation` binds the scope fingerprint, erasures and incarnation to the index generation.
Spatial ranking and fusion carry the same inputs across their ranking and generation fields.
`RankedPosition::binding` streams the final position and generation into the ranking digest after the last byte trim.
`join_answer` recomputes this binding when restoring the full right probe limit.
Changing one ordinal could otherwise skip a tied origin while preserving every query field.
This digest checks consistency.
It provides no authentication or evidence of prior delivery.
Recorded replay still compares the logical row or slice against the assigned predecessor.
`RankedWindow::finish_bounded` compares adjacent retained positions and the first exclusion before late charges can move the continuation left.
An equal full key across that boundary would disappear on exclusive resume.
This costs one linear pass over at most 128 hits or 4096 spatial rows and one exclusion, with constant extra space.
The heap still holds no image for the excluded key.
`Query.resume_tail` requires uniqueness at the cursor and uses the sorted split to derive both comparisons.
`Query.routed_page` uses the strict closed-ceiling exclusion from `Posting.vector_trim` for hit selection alone.
A recall certificate can preserve a first page while an omitted distance tie changes the next page.
`Query.regionPage` spends one unit per resolved canonical leaf, ID and place group before the residual, including groups producing zero hits.
A work cursor requires another group and names the last charged group with the maximal suffix.
`Read.Sections.rankedPlaces` uses `Visibility.Primary.nominate` to derive unique logical windows independently of replies.
`Query.selected_emission` joins those openings to `Posting.output_candidates` for every held timeline, then scores the admitted corpus and applies the exclusive position.
`Query.exact_emission` derives the split for `resume_tail` from the charged width and the adjacent comparison through the first excluded key.
For an exhaustive exact scan a terminal page therefore contains all remaining hits, including when every hit was filtered.
A spatial work stop instead follows `Query.region_eval` and may have no hit at all.
This reasoning assumes the physical place index, registry resolution and opened histories are complete and the score and key encoding preserve the native order.
An omitted assertion inside an otherwise valid history cannot be distinguished from absence by the heap.
`Query.held_native_pages` consumes `Read.Sections.held_domain` before applying edits or masks, even for an empty window.
`Query.signed_heap_page` uses `Posting.output_hydration` to derive the residual pieces from the signed delta of the timeline.
Ordered, text, vector and spatial point batches pass `require_point_groups` before flattening, including empty groups.
That check identifies missing slots and foreign rows, but a producer returning an incomplete history inside a valid slot still violates the pinned-source premise.
`Query.ordered_heap_page` consumes the ordered run drain with full position ordinals.
`Query.worst_first_charge` derives the first excluded key by replacing the prior key on each worst-first pop.
`Query.heap_frontier` composes that law with bounded insertion.
`RankOrder::compare_positions` supplies the heap, eviction and closed work cut from the same suffix comparison used by exact resume.
`Query.charged_delivery` relates the selected cursor and image charges to the independent final encoding check.
The encoder and projections are parameters, with prost length fidelity and actual heap ordering still external to Lean.
`Query.nativeScore` represents the finite nonnegative part of the native binary64 order, including negative zero before positive zero.
Numeric distance ceilings identify both zeros.
The unbounded KNN radius is internal and cannot be emitted as a distance.
BM25 validates the scored corpus before cursor pruning, cosine validates distances and router bounds in [0, 2], and geometry checks distances before the closed radius comparison.
These checks do not establish numerical accuracy, conservative cell bounds, geodesic cover completeness or cross-machine reproducibility.
Recall-only answers remain outside the exact theorem.
It establishes no completeness claim about an unpublished object or a missing catalog descriptor.

`Query::fuse_rank_bounded` consumes ordered text and vector windows before combining their projection evidence.
Equal selections and overlays allow one record, while each leg still supplies its own window, including misses.
`ReadResult::record_pages` checks the executed input slots before invoking retention.
A later budget refusal can leave retained bodies without delivering any page.
`RecordedAnswer::staged_dependencies` takes the common overlay directly for custody and expiry, including pre-residual corpus inputs.
A possible vector change follows the authenticated query into the same signed rank evaluator as fusion, including exact flat reads.
The logical report retains mode, exactness, distance bound, examined count and beyond-ceiling count.
The execution route is diagnostic.
For a one-hit page with distances 0, 1 and 2 and ceiling 1, moving the third candidate to 1 can preserve the winner and continuation while removing one exclusion.
The evidence still needs complete signed inputs at the predecessor and the original custody check before any equality shortcut.

## Aligned read representation

`AlignedFrameBuilder::try_build` owns the mutable allocation until the last epoch and the exact row count are complete.
A failed projection or reserve exposes no prefix, and the next build truncates to the alignment slack.
Growth moves the entire written prefix to the new aligned start.
The builder can therefore lend its result directly, saving one directory and padding walk.
Incoming adapter bytes and Bijection's arena lease still require full parsing before visiting any row.
`RTDB.Read.AlignedFrame` models this boundary on byte lists with absolute directory offsets.
It assumes successful allocation, stable shared bytes during the borrow and an independently admitted read.
An advisory sample can advance during staging while the returned page still belongs to the earlier cut.

## Page admission

The typed [page validator](../../rust/crates/typed/src/query/page_admission.rs) checks the source, rank slots, uniqueness, weighted score, ranking order and continuation of a fused result.
A decoder without the request can check row identity and rank attribution against the returned component footprints for either transport.
A client with the request additionally supplies its projection and staged origin checks.
Spatial joins use the same validator to bind left rows to their probes, count pairs with checked arithmetic and advance both cursors.
The host supplies row-level disclosure and evidence for each selected side.

## Pending deadlines on an embedded head

`MemoryDatabase::pending_deadlines` lists fired, unclaimed slots. A host that
also drives the clock calls `prepare_pending` before changing anything, records
the witnessed firing only when `may_fire` permits it, and calls `page`. A
suspended writer uses `suspended_page` with its lower clock bound. A retained
terminal can only report the frozen fired set. The host enforces the retention
hold and supplies its writer identity and tickets.

Both execution profiles use `rtdb_typed::pending::PendingScope`. Embedded has
one owner, Home. Placed rows use their row coordinates and synthetic wakeup
addresses use coordinate zero. Only unrestricted readers can observe wakeup
slots. Ordinary rows must have a live winning put admitted by the reader and
the family mask. The same selection of visible rows governs `next_deadline_for`.
A page discloses at most 128 events, defaults to 64 and checks one additional
visible event for clipping. A named table starts at the selected row or the
watermark row, then visits slots until the range ends or the page fills.
This bounds the output and lookahead. Hidden and unarmed rows can require a
longer scan. There is no separate per-read work quota on this local API.

Embedded offers the live watermark used by the Store scheduler. The token
seals the database, range, owner, hash window, reader, erase mask, cut and
last disclosed fired key. Resume is exclusive even when two roles share a
row. A new firing behind the frontier waits for the next pass. Only a cut
strictly inside an undone interval returns `Restored`. Restricted readers
receive the discontinuity without marker coordinates, and no raw page
progress. Hosted snapshot continuations, external writer seals and multi-owner
routing remain hosted facilities.
