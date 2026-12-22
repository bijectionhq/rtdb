# RTDB kernel link inventory

The emitter translates the first-order Verus subset in `vendor/translate.py`.
A mechanical equivalence uses the generated definition and the named Lean reference on opposite sides of an equality or iff.
An executable Rust function is connected to that definition by its checked Verus contract.
The emitter, its mappings and the adequacy of the projections are trusted parts of the bridge.

Feasibility is assessed at the boundary's proposed spec signature.
`Ready` means the signature can fit after the listed mappings, `Project` needs a separately checked finite representation or a result contract, and `Differential` needs an executable comparison.
Only the entries in `specs.json` are linked today.
Area owners can register additional links as the source definitions and projections land.

| Verus area | Lean reference and spec surface | Emitter fit and mappings | Foreign contracts or differential |
| --- | --- | --- | --- |
| `contributor_page` | `Read.Contributors.Cursor.initial`, `through`, `progress` and `spend` | Unsigned cursor counts are naturals. The held count and available budget fit 64 bits. Exact continuation and checked subtraction transfer without truncation. | Verus checks fragment bounds, guarded selection, strict byte and valid-start order and the actual last position. Lean's `redeemed` requires a chain starting at zero, canonical held order and eligible projected rows belonging to that held selection. |
| `decision_encoding` | `Transaction.DecisionEncoding.statement` and its parts over `typed/src/submit/decision/{framing,layout}.rs` `*_layout` | Sequences are byte lists; a Lean `Fin 256` maps to `UInt8` by `lift`, which is injective. `production_binds` gives `encoding_binds` over the production layout. | Verus `decision_encoding` checks that `encoding` writes the layout. `list_value`, `record_value`, `leaf_value` and `counted_four` give each value's layout; the recursion of `payload` over the typed value is not emitted. |
| `change_posting` | `Core.ChangePosting` ordered bytes, position, change key and published identity | Sequences are byte lists, positions are naturals, and table identity is parametric. | For indexed writes the caller supplies the changes table and a well-formed storage key. Verus separately checks that successful lowering passes the published bytes to the put constructor and keeps its output in order with the batch prefix and any unit or expiry entries. Cell materialization and storage remain separate obligations. |
| `logkeeper_law` | Pinned Logkeeper `Frontier.lossVerdict`, `Writer.raises`, `Credential.live` and `Budget.slots` | The generated definitions read Cargo and Lake's common git revision. Positions and charges are natural numbers, the carried ceiling is signed and the incident inputs are the writer's projections. | `Revocations::serve` and `settle_owed` serialize the ledger updates. `AnswerRelease::relayed` uses the peer fence, with the X-5 count conversion outside the link. The pin register owns the count and share installation is a separate premise. Unexecuted. |
| `fold` | `Readiness.readiness`, `Read.Ack.mayAcknowledge`, intake, `Recovery.Cover.admitsCheckpoint`, page guard and evidence maximum in `Log.Page`, `Log.Retained.{span, advance, retry}`, `Recovery.Tail.{pageLimit, deliverRecord, resume, anchorMatches}` and the replay reader `Logkeeper.Fold.Fold.{following, admits, admitsPagePosition, afterPage, afterTrim}` | The scan limit is the inclusive request width capped by a 64-bit `usize`. `Resume` distinguishes a held anchor from an installed checkpoint. `Delivery<T>` carries the original payload and checked successor. `Pass` carries the captured bound, `Span` distinguishes sealed reads from optional probes and `Continuation` controls the next pass. `PageProgress` and `TrimProgress` map to the fold law's verdicts. | The acknowledgement and readiness sources are SHARD-v1 models in `verification/verus/fold/` with no production caller. The async caller supplies the page, segment base, trim notice, digest, decoded record and section comparisons. |
| `retained_change_history` | `Read.Changes` cut and cursor expiry | Ready for cut ordering and refusal enum. Project page bounds and whole batches. | Range iteration and projection of the retained source by differential. |
| `checkpoint_readback` | `Recovery.Cover.Opening.place`, `Recovery.Tail.{extent, resumable}` and `Recovery.CheckpointReadback.{opening, namesPublication, sameImage, coveredHead, digestMatch}` over `tx/src/replay/checkpoint.rs`, `fold-persisted/src/catalog/readback.rs` and `tx/src/replay/anchor.rs` | `Placement` maps to `Opening.Placement` and `Extent` to `Tail.Extent`. `Scan`, `Image`, `Opened` and `Refused` are emitted from the source (the area's `types`); `link_opening` maps an image's root to the model's descriptor and its `before_publish` flag to the model's future flag. Positions are naturals, the recorded and published times are signed, and 32-byte digests enter as their list views. | `CheckpointReadback.selected_replay` composes the full projection with `opened`, clipping, the fold and ordered suffix receipts. `Tail.interrupted_handoff` restricts the resumable prefix to an adjacent extension after the anchor. Fetching, hashing, decoding, database ownership and the asynchronous installation caller remain obligations of `roots::open` and `Committed::open`. |
| `writer_recovery` | `System.Multi.Schedule.recoveryAdmits` and `System.Multi.SeatRecovery.Recovery.prefixAdmits` over `writer/src/pipeline/writer/recovery/cursor.rs` `admits` and `serves` | Positions and epochs are naturals; the installed end is an optional natural. `recovery_admits` proves both guards together are `SeatRecovery.Recovery.admits`. `kept_token` and `serving_token` prove they are when the Lean tokens of `System.Multi.SuccessionTokens` form. The contracts of `kept`, `Kept::serving` and `Serving::captures` hold tokens and are not emitted; `kept_ok`, `kept_lost`, `serving_some` and `captures_iff` restate them by reading. | The `Kept` and `Serving` tokens that carry these decisions through `recover_prefix` are checked in Verus `segment_boundary` (`laws::succession`, `laws::retry_after_succession`). That `catch_up` through the kept head recomputes the uninterrupted writer's record is `Schedule.replayed`, a model law, not a Rust refinement. |
| `after_erase` | `Read.EraseRepair.afterErase` over `typed/src/changes/after_erase.rs` `after_erase` | Three booleans to an optional boolean. `EraseRepair.follower_equals_fresh_read` is the law of the fold that uses it. | That `surviving_slices` clips each slice as `EraseRepair.uncovered` does is a randomized Rust test. That `RangeErasures::surviving` and `Table::surviving` pass the erase masks and the history newest first is call-site reading. |
| `watch_opening` | `Read.WatchOpening.unreported` over `adapter-server/src/cell/heads/route/pool_watch/subscription/opening.rs` `unreported` | Positions are naturals and the report is an optional natural. `opening_reaches` states what the coverage theorem uses. | That `Subscriber::next` sends the round after the feed sample, and that `Subscriber::changed` reports only past the last report, is call-site reading. `WatchOpening.Sampled` is a premise: the fresh round covers what was acknowledged before it, and the feed carries every later commit. |
| `quarantine_bound` | `System.SuccessorCut.reachesAcknowledged` and `System.SuccessorCut.reportsHeld` over `cell/src/lifecycle/quarantine_bound.rs` `reaches_acknowledged` and `writer/src/pipeline/quarantine/bound.rs` `bounds` | Positions are naturals; the writer's acknowledged end is an optional natural. `held_bound` composes both with `SuccessorCut.writerBound`. | That the bound's inputs are the decoded sent seal's `previous_last` (`Seats::quarantined`) and the occupant's acknowledged end read before `withdraw_writer` (`quarantine_writer`) is call-site reading. `Final` (a withdrawn writer acknowledges nothing more) is a premise, justified by the publish `Owned` token checked in Verus `retained_watch_ack`. |
| `seat_ownership` | `System.Multi.SeatOwnership.{admits,serves,continues,authorizes,succeeds,covers}` over `cell/src/lifecycle/tenure.rs` and `cell-membership/src/membership/absence_step.rs` | Epochs and versions are naturals. `install` and `reseat` restate the Verus contracts of `SealedTenure::select`, `confirm` and `Tenure::reseated`. | Whether the head names the seat (`matches_segment_tenure`, `matches_owned_tenure`) and whether the standing or segment is the one decided on are call-site readings, passed as booleans. |
| `seat_machine` | `System.SuccessorCut.Seat.step` over `writer/src/pipeline/seat/phase.rs` `seat_step` (helpers `SeatEpochs::admits`, `occupied` in `seat/occupancy.rs`) | Epochs are naturals; the Verus set of taken credentials is the Lean `held` predicate (`modelOf`); events map one to one (`eventOf`). | That `seat_step` is what the production transitions do is Verus `retained_watch_ack` (`Phase::start`, `vacate`, `take_out`, `put_back` ensure it); that the epoch `SeatPhase::occupy` passes is the speculation's own writer epoch is call-site reading. |
| `receipt_evidence` | `System.Multi.SuccessionTokens.readsLog`, `readsSettled` and `readsOwned` over `writer/src/pipeline/receipt_evidence.rs` `reads_log`, `reads_settled` and `reads_owned`, and `owesNone` over `log/src/seat/owed.rs` `owes_none` | Positions and counts are naturals. `owned_settled` gives the applied-rows premise of `SuccessionTokens.checked_answer` from the production guard. | `CurrentReceipts` and `Recorded` have private fields and `OwedRows` changes in place, which the emitter does not translate. Verus area `receipt_evidence` proves that the token forms and a receipt opens exactly under these guards, and that the counts track the rows (`tracks`). What each number is, and that a burst holds no erase or restore (`Work::batchable`), is call-site reading. |
| `cap_settlement` | `System.Compose.CapSettlement.{reachedBy, needsCap}` over `fold-persisted/src/history/settlement/decision.rs` `reached` and `needs` | Coordinates and markers are naturals; the highest cap is an optional natural. `settled_run` and `settled_manifest` use `needsCap` on the highest cap. | The contract of `decide` quantifies over the head's caps and everything it holds, and is not emitted. That `held` lists every file and manifest, and that a manifest offloaded after a cap was born holds no run the cap hides (`HeadState::check_cold_archive`), are call-site reading. |
| `root_cover` | `System.Compose.CutCoverage.{liveThrough, reachesCut, needsFile, timesLeave}` over `fold-persisted/src/live/coverage.rs` `lives`, `reaches`, `owes` and `timed` | Positions are naturals; a table's oldest live row and its flushed position are optional naturals. `CutCoverage.rootable_iff` reads `liveThrough` as `GroupCut.Rootable`. | The contract of `decide` over a sequence of tables, `selects` and `clear` quantify over the sequence and are not emitted: the laws over whole groups are Verus `root_cover` only. `outlasts` compares a signed time with a natural deadline and names `i64::MAX`; it is not emitted. That callers pass each table's own oldest row and flushed position is call-site reading (`HeadState::coverage`, `flush_cut`). |
| `register_edit` | `System.Multi.RegisteredDrop.Kept` over `reclaim-ledger/src/collection/boundary.rs` `cuts_kept` | Covered cuts are lists of naturals. `kept_by_cuts` proves in Verus that `reaches`, the contract of `RootRegister::edited`, is `cuts_kept` of the two registers' cuts. | `reaches` itself is not emitted: the emitter reads no bounded or defaulted type parameter, and `CoveredRoot<E: Copy = Coverage>` has both. That a newest entry's object is stored is a premise of `RegisteredDrop.Move.edit`, not of this contract. |
| `codec` | `Recovery.Image` checkpoint and restore | Differential for full round trip and canonical serialized bytes. | Reuse frame and digest projections. Codec, compression and storage parsers have native contracts. |
| `receipt_step` | `Cell.ReceiptRace.admitStep` and `finishStep` | `link_admission_code` and `link_finish_code` link coded admission and finish steps over Int, with the receipt projected to presence, request match and recorded outcome. | The request fingerprint is compared by the caller and enters as a `bool`; the store race is `RTDB.Cell.ReceiptRace`'s. |
| `membership_step` | `Cell.Membership.renew` | `link_renew_code` links `plan_renew` then `renew_step` on a coded presence and write outcome over Int tags. | Classifying the write and readback is `renew_once`'s, bound by `shells/membership.json`; the snapshot steps are Verus contracts only. |
| `reclaim_kernel_step` | `Reclaim.Kernel.project`, `compactThrough`, `retentionHoldActive`, `decideRemoval`, `endingSkipsCoverage`, `Ending.lost` and `unreadStep` over `reclaim/src/kernel_step.rs` (b3217c23bf) | `link_projects_known`, `link_compacts_through` and `link_hold_until` link the production contracts over Int, with the range count as `countIn`, the pin and the witness's lower bound; `link_removal_code`, `link_skips_code`, `link_lost_code` and `link_unread_code` link coded projections of `removal_step`, `skips_coverage_step`, `lost_step` and `unread_step`. | `reach(..)?` answers `reached` (and aborts on missing evidence) before `removal_step`; the deadline passed to `retention_hold_step` is `disposeDue`'s, bound by `shells/reclaim-kernel-step.json`. `disposal_step` is not linked: `verdictWith` decides over the whole `Evidence`, so its contract `disposal_of` restates it clause for clause in Verus. |
| `system_time` | `Core.History.Time.assign` | Ready over Int for recorded time and request enum. | Check signed wire bounds explicitly, including the reserved ceiling. |
| `temporal` | `Core.Temporal` window, basis admission, step and answer | Ready for windows and admission with basis, selectors and outcome carrier. Project step to the affected entity and answer to point selection. | Resolver indexes and row construction by differential. |
| `three_valued` | `Query.Relational.{conj, disj, neg, decided}` over `value/src/truth.rs` `and`, `or`, `not` and `compared` | Truths are `Option<bool>` on both sides, with `None` unknown. The contracts name the spec functions `conjunction`, `disjunction` and `negation` over `rank`, emitted as helpers. | Verus `three_valued` checks the executable bodies and that every row of `and_words`, `or_words`, `not_words` and `test_words` is the scalar connective of that row. That the callers in `rtdb-eval` and `rtdb-query-operators` map `Value::Null` and `Value::Undefined` to unknown and keep absent validity words all known is call-site reading. |
| `key_order` | `Query.Relational.{byRank, byAbsence, directed}` over `value/src/key_order.rs` `by_rank`, `by_absence` and `directed` | Rust `Order` is Lean `Ordering` and family ranks are `u8` read as `Nat` (`link/mappings.py`). | Verus `key_order` checks the executable bodies. That `OrderKey::cmp`, `Direction::compare_key` and `compare_row` call them, and the order within each family, are call-site reading and separate obligations. |
| `scalar_order` | `Query.Relational.{byValue, boolOrder}` and `Ordering.then` over `value/src/scalar_order.rs` `int_order`, `bool_order` and `then_order` | Rust `Order` is Lean `Ordering`; integers are Verus `int` read as Lean `Int`. | Verus `scalar_order` checks `integers`, `bools` and `then` against the specs. `OrderKey::cmp` calls them for integers, references, days, nanosecond lengths, intervals, instants and ranges, and orders text, keywords, binary values and UUIDs by `lex_native::compare`, whose contract is `Relational.contracted_refl`/`contracted_swap`'s premise (call-site reading). Decimals, floats (`float_bits`), dates beside instants and nested collections are separate obligations. |
| `join_sides` | `Query.OuterJoin.{keepsProbe, tracksBuild, extendsProbe}` over `query-operators/src/join_sides.rs` `keeps_probe`, `tracks_build` and `extends_probe` | Rust `Kept` maps to the Lean inductive (`link/mappings.py`). | Verus `join_sides` checks the bodies. That `batch_join` maps each `JoinKind` to its `Kept` (`kept`), calls `extends_probe` at the three null-extension sites, and that one probe row's emitted positions are its accepted build rows in table order (`probe_output_is_match`'s `filter`), are call-site reading. |
| `join_push` | `Query.OuterJoin.{nullExtends, pushesInto}` over `plan/src/join_push.rs` `null_extends` and `pushes_into` | Rust `Preserved` maps to the Lean inductive (`link/mappings.py`). | Verus `join_push` checks the bodies. That the optimizer maps each `JoinKind` to its `Preserved` (`preserved`) and gates both one-sided selection moves on `pushes_into` is call-site reading; the soundness of the move is `select_pushes_into_carried` (any join emitting pairs that carry the side row) with `Relational.select_pushes_into_join` for inner joins. |
| `sql_scoping` | `Query.Scoping.scoping` over `sql/src/scoping.rs` `scoping` | Rust `Lookup` and `Scoping` map to the Lean inductives (`link/mappings.py`). | Verus `sql_scoping` checks the body. That `ColumnBindings::lookup` classifies a scope as `Found`, `Missing`, `Ambiguous` or `Ungrouped` as Lean `lookup` does, and that `resolve_column` searches the local scope and then the visible outer ones outward, is call-site reading. |
| `sql_resolution_candidate` | `Core.Resolve` bounded add | The typed counter admission agrees with the inclusive bounds. | SQL plan execution and predicate evaluation are outside the first-order emitter. |
| `apply_before_observe` | `Core.Resolve.Pipeline.publish` and `publication_excludes_reentry` | `may_observe` projects success of the consuming record callback in `TransactState::apply_staged`. | `install_head` folds catalog events before installing replay or staged adoption. The projection omits digest authenticity, the mapping from sparse grants to pipeline slots, host ordering and caller delivery. |
| `label_projection` | `Read.Visibility.project` | Ready over finite label sets, projected rows and outcomes. | Project labels from canonical sets and finite maps before comparison. |
| `compaction_step` | `Repr.Merge` visibility and merge step | Project one winner or emission decision to ordered cursor heads and precedence. Full heap mutation is differential. | Heap contract needs stable ordering, multiset preservation and correct peek/pop. |
| `compaction_heap` | `Repr.Heap` comparator and choice | Ready for projected sort keys and lexicographic decisions. | Heap representation and mutable borrow behavior are native. |
| `catalog_publish` | `Repr.Catalog.publish` | Project a checked publication to one revision and the touched table's inventory. | `imbl::OrdMap` and `BTreeMap` need lookup, insert, deletion, ordered iteration and unchanged-other-key contracts. Full apply by differential until those projections exist. |
| `dated_file` | `Read.FileReach.meets` over `format/src/trie/reach_step.rs` `meets` | Ready over Int. | Verus `dated_file` checks `may_show` and `may_supersede`. That `select_pages` applies them to each page as `scan_reads_the_row` asks is tested. |
| `page_summary` | `Repr.Summary.summarize` | Ready for bounds and join over position, time and IID range. | Arrow readers supply validated ranges. |
| `iid_partition` | `Repr.Layout` IID partition and sibling ordering | Ready for byte-list projections and scalar comparisons. | Link signed Arrow word comparisons via the IID byte-rank proof. Check fixed width. |
| `trie_leaf_merge` | `Repr.Layout` leaf emission | Project the selected child and row rank. | Arrow rows and the mutable leaf cursor by differential. |
| `trie_leaf_load` | `Repr.Layout` row and path validity | Ready for index bounds and range membership. | Project Arrow lengths, slices and run-end tables. |
| `reclaim_kernel` | `Reclaim.belowHistoryFloor` over `reclaim/src/history.rs` `below_history_floor` | Ready over positions, an optional cap and the floor time. | The rest of the old reclaim kernel was deleted at `d2aee7a227`; see [Retired link areas](#retired-link-areas). The Pass D decision kernel links through `reclaim_kernel_step`. |
| `key_state` | `Erase.Keys` generation ownership and legal transitions | Ready with state, generation and key-reference variants. | KeyService cryptographic trust belongs to the platform. |

For projected maps, prove the relevant lookup and update commutation before linking any decision that reads them.
For each differential-only surface, compare the owner's Lean `Exec` twin against Rust using regenerated seeded fixtures.
Passing a projected link establishes the stated equivalence for that projection.

## Fold design names

The design names in D.4 refer to the following registered projections and differential checks.
The [fold area notes](areas/fold/README.md) describe the ordering and encoding checks in more detail.

| Design name | Maintained check |
| --- | --- |
| `link_decide` | `link_decision_code` relates the cursor decisions to their Lean counterparts. |
| `link_admit` | `link_published_in_evidence` links the publication-evidence predicate. |
| `link_rank` | `Recovery.Select.rank_sound_greatest` and the native rank tests check ordering on each side. The cross-language ordering equivalence remains open. |
| `link_bases` | `link_eligible_position` links membership. `Recovery.Select.bases_sorted` and the native bases tests check ordering on each side. The equivalence for the whole ordered list remains open. |
| `link_readiness` | `link_readiness_code` relates the readiness verdicts. |
| `link_may_acknowledge` | `link_may_acknowledge` relates the durable and applied cuts and the read-back verdict. |
| `link_cover_edges` | `link_first_suffix_position` links the first position of the covered suffix. The full edge projection remains open. |
| `link_intake_admit` | `link_advances_coordinate_order` relates admission against a prior source coordinate. |
| `link_resume_point` | `link_next_ordinal` relates the successor ordinal, including the native bound. |
| `link_changes` | `link_changes` under `retained_change_history` relates change-range admission. |

The former `link_step` and `link_sigma_cat` fold differential and install-refusal fixture are archived at [RTDB revision b4033d9565](https://github.com/bijectionhq/rtdb/blob/b4033d9565fb016431455682a23aba12fb63d3f5/verification/rtdb/RTDB/Recovery/Oracle.lean).

## Registered theorem names

These names come from the current area manifests and their matching equivalence files.

| Area | Registered theorems |
| --- | --- |
| `apply_before_observe` | `link_may_observe` |
| `catalog_publish` | `link_erase_is_between`, `link_held_input`, `link_life_contains`, `link_lower_set_can_close`, `link_tail_is_adjacent`, `link_erase_covers_input`, `link_erase_position_matches`, `link_erase_position_matches_split` |
| `change_posting` | `link_ordered_spec`, `link_position_spec`, `link_changes_key_spec`, `link_published_spec` |
| `checkpoint_readback` | `link_placement`, `link_extent`, `link_resumable`, `link_names_publication`, `link_same_image`, `link_covered_head`, `link_digest_match` |
| `decision_encoding` | `link_count_layout`, `link_framed_layout`, `link_kind_layout`, `link_tagged_layout`, `link_joined_layout`, `link_many_layout`, `link_option_layout`, `link_field_layout`, `link_address_layout`, `link_group_layout`, `link_deadline_layout`, `link_cancelled_layout`, `link_applied_layout`, `link_refused_layout`, `link_statement_layout` |
| `writer_recovery` | `link_admits`, `link_serves` |
| `after_erase` | `link_after_erase` |
| `watch_opening` | `link_unreported` |
| `quarantine_bound` | `link_reaches_acknowledged`, `link_bounds` |
| `seat_machine` | `link_admits`, `link_seat_step` |
| `receipt_evidence` | `link_reads_log`, `link_reads_settled`, `link_reads_owned`, `link_owes_none` |
| `cap_settlement` | `link_reached`, `link_needs` |
| `root_cover` | `link_lives`, `link_reaches`, `link_owes`, `link_timed` |
| `register_edit` | `link_cuts_kept` |
| `codec` | `link_supported_codec` |
| `compaction_heap` | `link_all_heads` |
| `compaction_step` | `link_earlier`, `link_marker_may_elide`, `link_precedes`, `link_visible_cell`, `link_below_erase_position`, `link_cell_closed_by_horizon`, `link_balanced` |
| `contributor_page` | `link_initial`, `link_through`, `link_progress`, `link_spend` |
| `dated_file` | `link_meets` |
| `fold` | `link_may_acknowledge`, `link_advances_coordinate_order`, `link_next_ordinal`, `link_readiness_code`, `link_following`, `link_admits_checkpoint`, `link_admits_entry`, `link_admits_page_position`, `link_page_limit`, `link_page_start`, `link_observed_head`, `link_retained_span`, `link_retained_next`, `link_retained_retry`, `link_deliver`, `link_resume`, `link_anchor_matches`, `link_after_page`, `link_after_trim` |
| `iid_partition` | `link_valid_path` |
| `interval_intersection` | `link_intersects`, `link_project` |
| `key_state` | `link_creation_tag`, `link_destruction_tag` |
| `label_projection` | `link_project` |
| `live_iid_contents` | `link_addresses_cell` |
| `live_row_address` | `link_ordered_starts` |
| `page_summary` | `link_minimum_bound`, `link_range_position_covers` |
| `bound_cutoff` | `link_may_consult`, `link_breaks_ties_by_iid`, `link_iid_before`, `link_row_before` |
| `reclaim_kernel` | `link_history_floor_refuses` |
| `retained_change_history` | `link_changes`, `link_changes_erasure_masks`, `link_pending` |
| `search_member` | `link_begins_by` |
| `search_visibility` | `link_merge_rule`, `link_can_shadow_rule` |
| `search_windows` | `link_scans_document` |
| `three_valued` | `link_and`, `link_or`, `link_not`, `link_compared`, `link_membership`, `link_absent_equality` |
| `key_order` | `link_by_rank`, `link_by_absence`, `link_directed` |
| `scalar_order` | `link_int_order`, `link_bool_order`, `link_then_order` |
| `join_sides` | `link_keeps_probe`, `link_tracks_build`, `link_extends_probe` |
| `join_push` | `link_null_extends`, `link_pushes_into` |
| `sql_scoping` | `link_scoping` |
| `sql_resolution_candidate` | `link_counter_sum_is_bounded` |
| `receipt_step` | `link_admission_code`, `link_finish_code` |
| `membership_step` | `link_renew_code` |
| `seat_ownership` | `link_admits`, `link_serves`, `link_continues`, `link_authorizes`, `link_succeeds`, `link_covers` |
| `reclaim_kernel_step` | `link_projects_known`, `link_compacts_through`, `link_hold_until`, `link_removal_code`, `link_skips_code`, `link_lost_code`, `link_unread_code` |
| `system_time` | `link_assign` |
| `temporal` | `link_genesis_admits`, `link_admits_event`, `link_step`, `link_window`, `link_admission`, `link_query_clock`, `link_recency_bound_step`, `link_point_cell_clip`, `link_join_coverage`, `link_overwrite_at` |
| `trie_leaf_load` | `link_ordered` |
| `trie_leaf_merge` | `link_ordered` |

## Retired link areas

These areas bound code that has since been deleted. Their `specs.json` entries, equivalences and controls are gone; the Lean references they linked stay unless noted.
None of them binds SHARD-v1 code, so none is held for the shard restore.

| Area | Bound source and theorems | Deleting commit | Disposition |
| --- | --- | --- | --- |
| `erase_kernel` | `reclaim/src/erase.rs` `arm_timely_spec`, `withheld_decision`, `inherited_bound_spec`, `rearm_due_spec`, `publication_tag_spec`, `receipt_order_spec` (`link_*` to `RTDB.Erase.{Timed,Forks,Ledger,Receipts}`) | `d2aee7a227` | Gone by design: the arm/withhold/rotation erasure design was deleted (Pass D `RECONCILED.md`, cited in `d2aee7a227`'s law table). `areas/erase_kernel/fixtures.tsv` stays only because `oracle/Main.lean` still reads it for `RTDB.Erase.Exec.emit`; Pass P4 retires it. |
| `reclaim_kernel` (all but `link_history_floor_refuses`) | `reclaim/src/decision.rs` `grantable`, `installed`, `may_install`, `interval_live`, `uncovered_beside`, `admit`, `classify_fault`, `clip_first`, `history_hold_due`, `source_trim_bound`, `recovery_suffix` | `d2aee7a227` | Gone by design: the reclaim State/Edges/grant/clip/feed-hold kernel was deleted. Its successor decisions are the Pass D kernel (`reclaim/src/{evidence,reach,removal,disposal,due,physical}.rs`), proved in `RTDB.Reclaim.Kernel` and bound by `shells/{disposal-tombstone,reverse-birth}.json`, and linked through `reclaim_kernel_step` since `kernel_step.rs` (b3217c23bf). `link_history_floor_refuses` moved with `below_history_floor` to `reclaim/src/history.rs` and stays registered. |
| `activation` | `tenure/src/activation_rules.rs` `can_publish` (`link_can_publish`) | `0345333a1a` | Retired with the tenure crate; `RTDB.Multi.Activation` stays. |
| `takeover_policy` | `tenure/src/policy_rules.rs` `classify_spec` (`link_classify_spec`) | `0345333a1a` | Retired with the tenure crate; `RTDB.Writer.Policy` stays. |
| `writer_session` | `tenure/src/session_rules.rs` (`link_next_epoch`, `link_handoff_ok`, `link_claim_outcome`, `link_may_serve`, `link_may_append`, `link_install_matches`, `link_can_retake`, `link_ack_if_applied`, `link_can_refuse`, `link_retry_target`) | `0345333a1a` | Retired with the tenure crate; `RTDB.Writer.Session` stays. |
| `certified_checkpoint` | `format/src/publication_identity.rs` `same_publication_digest` (`link_same_publication_digest`) | `e70a76bbc5` (unregistered); the source was deleted at `7eca7f4dec` | Retired with classic replication. |
| `readback_identity` | the Verus area projection `matching_sequence` (`link_matching_sequence`) | `e70a76bbc5` | Retired with classic replication. |
| `maintenance_class` | the Verus area law `remaining_checkpoint_records` (`link_remaining_checkpoint_records`) | `e70a76bbc5` | Retired with classic replication. |
| `pin_charge` | `RTDB.Core.PinCharge`, `Logkeeper.Budget.slots` | Production `charged`, `count_step`, `surviving`, `default_slots` and `admits` in history/src/pin_charge.rs. | The value budget foreign leaf is 24's `logkeeper-count-admits-one`. Shell capacity-refusal binds register iteration, selector equality, arming projections, same-request grouping and the selected class limit. Verus requires a preceding member count below usize::MAX. linked_installation uses the checked survivor reserves for other classes. The linked operator scan is bounded by twice the limit with complete distinct request buckets. |

No link area binds `hosted_transaction_evidence`, `fold_format_floor` or another area retired on 2026-12-07 beyond those above; every registered area's source file, linked definitions and control `find` strings were checked present and unique at the commit that added this section.
