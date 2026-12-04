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
| `fold` | `Recovery.Cursor.decide/stepCut`, `Install.admit`, `Select.{rank,bases,baseFor}`, `Readiness.readiness`, `Read.Ack.mayAcknowledge`, cover edges, intake, changes and `sigma_cat` | Ready for decision, readiness, ack and intake using a cursor shape and the decision/readiness/refusal enums. Project mutable step to its cut, digest and verdict, and admit to summary clauses. Split rank into membership and order. | Project retained maps and catalog digests as sorted bindings. Use differential for fold, install, changes materialization and digest encoding. |
| `replica_admission` | `Log.Kafka.staleTerm`, `classifySequence`, `TermFence.admit`, barrier read-back | `link_fences_superseded` links the signed comparison over Int. Project sequences, term position, verdict and admission as a first-order branch result. Today's multi-clause executable contract needs a separate spec surface. | Check bounded signed conversion and overflow against production. Barrier durability and invocation order are broker obligations. |
| `certified_checkpoint` | `Recovery.Image` and `Install` membership, positions and digests | Project the decoded certificate to digest and position fields with matching versions. | Opaque hash and cryptographic verification. Root and closure restore by differential. |
| `framing_decoders` | `Core.History` frame, header, entry and stored digest | Ready for projected tag and header checks using byte sequences and enums. | Project slice lengths and numeric ranges. Frame codec, native decoding and authenticated envelopes by differential. |
| `readback_identity` | `Read.Ack` coordinate and chain equality | Ready for booleans and records carrying a position, digest, and ownership flag. | Digest bytes and writer identity are supplied by the shell. |
| `retained_change_history` | `Read.Changes` cut and cursor expiry | Ready for cut ordering and refusal enum. Project page bounds and whole batches. | Range iteration and projection of the retained source by differential. |
| `codec` | `Recovery.Image` checkpoint and restore | Differential for full round trip and canonical serialized bytes. | Reuse frame and digest projections. Codec, compression and storage parsers have native contracts. |
| `system_time` | `Core.History.Time.assign` | Ready over Int for recorded time and request enum. | Check signed wire bounds explicitly, including the reserved ceiling. |
| `temporal` | `Core.Temporal` window, basis admission, step and answer | Ready for windows and admission with basis, selectors and outcome carrier. Project step to the affected entity and answer to point selection. | Resolver indexes and row construction by differential. |
| `idempotency_window` | `Core.Resolve` retry decisions and redacted receipt outcomes | Ready over position, time, body digest and receipt/outcome enum. | Project lookup of the scoped retry key from a finite map. |
| `sql_resolution_candidate` | `Core.Resolve` resolution basis and eligible guards | Ready for comparisons over the candidate's applied and observed cuts. | SQL plan execution and proof of predicate evaluation are outside the first-order emitter. |
| `apply_before_observe` | `Core.Fold` and `Read.Ack` application before publication | Ready for an explicit applied/observed pair and transition guards. | Host-level ordering needs the I/O trace check. |
| `label_projection` | `Read.Visibility.project` | Ready over finite label sets, projected rows and outcomes. | Project labels from canonical sets and finite maps before comparison. |
| `compaction_step` | `Repr.Merge` visibility and merge step | Project one winner or emission decision to ordered cursor heads and precedence. Full heap mutation is differential. | Heap contract needs stable ordering, multiset preservation and correct peek/pop. |
| `compaction_heap` | `Repr.Heap` comparator and choice | Ready for projected sort keys and lexicographic decisions. | Heap representation and mutable borrow behavior are native. |
| `catalog_publish` | `Repr.Catalog.publish` | Project a checked publication to one revision and the touched table's inventory. | `imbl::OrdMap` and `BTreeMap` need lookup, insert, deletion, ordered iteration and unchanged-other-key contracts. Full apply by differential until those projections exist. |
| `page_summary` | `Repr.Summary.summarize` | Ready for bounds and join over position, time and IID range. | Arrow readers supply validated ranges. |
| `iid_partition` | `Repr.Layout` IID partition and sibling ordering | Ready for byte-list projections and scalar comparisons. | Link signed Arrow word comparisons via the IID byte-rank proof. Check fixed width. |
| `trie_leaf_merge` | `Repr.Layout` leaf emission | Project the selected child and row rank. | Arrow rows and the mutable leaf cursor by differential. |
| `trie_leaf_load` | `Repr.Layout` row and path validity | Ready for index bounds and range membership. | Project Arrow lengths, slices and run-end tables. |
| `reclaim_kernel` | `Reclaim` reach, owner/edge steps, grant, settle, trim and interval queries | Ready for finite pass and settlement checks, edge/name variants and interval overlap. Project reach to a bounded executable enumeration. | Transitive closure and mutable ledger maps need checked ordered projections or differential. CAS is a shell premise. |
| `erase_kernel` | `Erase` taint, arm, admit, clip, fork, plan, withhold and receipt decisions | Ready for cut/interval decisions and sum-type projections. Project planner effects to a finite ledger delta and receipt coordinates. | Map/graph composition by differential. Use only explicit clock samples at the timed boundary. |
| `key_state` | `Erase.Keys` generation ownership and legal transitions | Ready with state, generation and key-reference variants. | KeyService cryptographic trust belongs to the platform. |
| `envelope` | `Erase.Keys` and `Erase.Receipts` authenticated binding | Ready for first-order AAD field projections and version guards. | Serialization and randomized authenticated encryption by differential and native crypto contracts. |
| `writer_session` | `Writer.Session` admission, session step and next epoch | Project the session decisions as tagged values. | Keepers decide admission after a committed release. The native withdrawal regression checks release effect order and fresh re-claim. |
| `takeover_policy` | `Writer.Policy.classify` | Match the six activation outcomes by their production codes. | The journal adapter excludes released tenures from own serving views. |
| `activation` | `Multi.Activation.canPublish` | Check terminal or drained predecessor authority and the exact successor base. | The name lifecycle supplies evidence of the predecessor cut. |

For projected maps, prove the relevant lookup and update commutation before linking any decision that reads them.
For each differential-only surface, compare the owner's Lean `Exec` twin against Rust using regenerated seeded fixtures.
Passing a projected link establishes the stated equivalence for that projection.

## Fold design names

The design names in D.4 refer to the following registered projections and differential checks.
The [fold area notes](areas/fold/README.md) describe the ordering and encoding checks in more detail.

| Design name | Maintained check |
| --- | --- |
| `link_decide` | `link_decision_code` relates the cursor decisions to their Lean counterparts. |
| `link_step` | The fold differential compares the cursor decision and the installed result of replaying native deliveries with the Lean oracle. |
| `link_admit` | `link_announced_in_evidence` links the publication-evidence predicate. The fold differential compares install refusal classes. |
| `link_rank` | `Recovery.Select.rank_sound_greatest` and the native rank tests check ordering on each side. The cross-language ordering equivalence remains open. |
| `link_bases` | `link_eligible_position` links membership. `Recovery.Select.bases_sorted` and the native bases tests check ordering on each side. The equivalence for the whole ordered list remains open. |
| `link_readiness` | `link_readiness_code` relates the readiness verdicts. |
| `link_may_acknowledge` | `link_may_acknowledge` relates the durable and applied cuts and the read-back verdict. |
| `link_cover_edges` | `link_first_suffix_position` links the first position of the covered suffix. The full edge projection remains open. |
| `link_intake_admit` | `link_advances_coordinate_order` relates admission against a prior source coordinate. |
| `link_resume_point` | `link_next_ordinal` relates the successor ordinal, including the native bound. |
| `link_changes` | `link_changes` under `retained_change_history` relates change-range admission. |
| `link_sigma_cat` | The fold differential compares the native pre-hash encoding to `Recovery.Oracle.sigmaBytes`. |

## Registered theorem names

These names come from the current area manifests and their matching equivalence files.

| Area | Registered theorems |
| --- | --- |
| `activation` | `link_can_publish` |
| `apply_before_observe` | `link_may_observe` |
| `catalog_publish` | `link_erase_is_between`, `link_held_input`, `link_life_contains`, `link_lower_set_can_close`, `link_tail_is_adjacent`, `link_erase_covers_input`, `link_erase_position_matches` |
| `certified_checkpoint` | `link_same_publication_digest` |
| `codec` | `link_supported_codec` |
| `compaction_heap` | `link_all_heads` |
| `compaction_step` | `link_earlier`, `link_marker_may_elide`, `link_precedes`, `link_visible_cell`, `link_below_erase_position`, `link_cell_closed_by_horizon` |
| `envelope` | `link_context_suffix` |
| `erase_kernel` | `link_arm_timely_spec`, `link_withheld_decision`, `link_inherited_bound_spec`, `link_rearm_due_spec`, `link_publication_tag_spec`, `link_receipt_order_spec` |
| `fold` | `link_may_acknowledge`, `link_announced_in_evidence`, `link_first_suffix_position`, `link_advances_coordinate_order`, `link_next_ordinal`, `link_eligible_position`, `link_readiness_code`, `link_decision_code`, `link_claim_code` |
| `framing_decoders` | `link_bounded_field_end` |
| `idempotency_window` | `link_redacted_retry`, `link_advance_retry_clock` |
| `iid_partition` | `link_valid_path` |
| `interval_intersection` | `link_intersects`, `link_project` |
| `key_state` | `link_creation_tag`, `link_destruction_tag` |
| `label_projection` | `link_project` |
| `live_iid_contents` | `link_addresses_cell` |
| `live_row_address` | `link_ordered_starts` |
| `maintenance_class` | `link_remaining_checkpoint_records` |
| `ordered_replay` | `link_classify_replay_block`, `link_replay_complete` |
| `page_summary` | `link_minimum_bound`, `link_range_position_covers` |
| `rank_cutoff` | `link_can_stop`, `link_can_stop_with_uuid` |
| `readback_identity` | `link_matching_sequence` |
| `reclaim_kernel` | `link_grantable`, `link_installed`, `link_may_install`, `link_interval_live`, `link_uncovered_beside`, `link_admit`, `link_classify_fault`, `link_clip_first`, `link_history_hold_due`, `link_history_floor_refuses`, `link_source_trim_bound`, `link_recovery_suffix` |
| `replica_admission` | `link_confirm_barrier`, `link_fences_superseded` |
| `retained_change_history` | `link_changes`, `link_changes_erasure_refused`, `link_pending` |
| `search_member` | `link_begins_by` |
| `search_visibility` | `link_merge_rule`, `link_can_shadow_rule` |
| `search_windows` | `link_scans_document` |
| `sql_resolution_candidate` | `link_counter_sum_is_bounded`, `link_release_candidate` |
| `system_time` | `link_assign` |
| `takeover_policy` | `link_classify_spec` |
| `temporal` | `link_admit`, `link_step`, `link_window`, `link_admission`, `link_query_clock`, `link_recency_bound_step`, `link_point_cell_clip`, `link_join_coverage`, `link_overwrite_at` |
| `trie_leaf_load` | `link_ordered` |
| `trie_leaf_merge` | `link_ordered` |
| `writer_session` | `link_next_epoch`, `link_handoff_ok`, `link_claim_outcome`, `link_may_serve`, `link_may_append`, `link_install_matches`, `link_can_retake`, `link_ack_if_applied`, `link_can_refuse`, `link_retry_target` |
