# Proof trace

| Obligation | Production correspondence | Proof |
| --- | --- | --- |
| P1 `RevokeCustodyGroup` and `RevocationTaintsNoFileItCannotReach` | `fold/src/catalog/taint.rs` `Revocation::taints`, `fold/src/catalog/pages.rs` `TableTries::of` | `catalog_publish` contracts on `revocation_taints_input` and the exclusion and inclusion laws |
| P1 `DecideRevokedInput` | `fold/src/catalog/publish.rs` `TableCat::decide_files` and `decide_derived` | `catalog_publish` contract on `revocation_witness_covers_input` and the stale-plan and listing-output laws |
| P2 `RecordCustodyIndex` | `format/src/custody_index.rs` `with_page` and `with`, and `format/src/metadata.rs` `LeafMetadata::measure` and `MetadataBuilder::write_leaf` | `file_never_omits_group`, `file_is_any_iff_over_bound` |
| P2 `CustodyIndexNeverASubset` | `format/src/custody_index.rs` `of_file` and `Summary::custody`, and `fold/src/catalog` `TableCat::custody` and `fold/src/catalog/pages/tables.rs` `TopTables::put_table` | `missing_index_is_any`, `table_covers_each_live_file`, `any_live_file_makes_table_any`, `table_records_known_live_files` |
| P3 `NativeSqlCheckpointReads` | `cell/src/local_catalog.rs` `PlacementToken::{placed, rolled, continues}` and `LocalCatalog::placement_for` | `RTDB.Serve.Placement` `continues_minted_iff`, `rolled_chain`, `fresh_head_refuses_an_earlier_placement` |
| P4 custody destroy disposal and masking guard | `erasure/src/passes/collection.rs` `discharge_before_disposal`, `refuse_while_owed`, `forget_ended`; `erase_ledger.rs` `MaskedThrough`; `writer/src/domain.rs` `destroy_custody`; `fold/src/meta/fold_meta/missing_key.rs` | `RTDB.Erase.CustodyDestroy` and `shells/custody-destroy.json` |
| P5 `TypedRange` ordering | `types/src/id.rs` `EntityId::{handle_parts, handle_bytes}` and `TypedRange::{contains, between}` | `RTDB.Query.TypedRange` `handle_bytes_order`, `contains_iff_half_open`, `typed_endpoints_membership`, `between_refuses_mixed_endpoints` |
| P6 adapter erase receipts | `erasure/src/passes/adapter_erase.rs` `erase_rows`, `never_committed`, `writer/src/multi/erase_port.rs` `ErasureView::committed_since`, and `erasure/src/passes/erase_progress.rs` `record_attempt` | `RTDB.Erase.AdapterRetry` `at_most_one_erase_per_key`, `committed_without_receipt_expires`, `fresh_key_reissue_masks_its_subjects` |
| P7 parked terminal lifecycle ordering | `cell/src/decide.rs` `expected_time_holds` and `successor_fork`, and `cell/src/lifecycle/terminal.rs` `seal_terminal` | `shells/terminal-successor.json` checks both gates before the lifecycle selects `TerminalMode::Order` |
| P8 document payloads, rebuilt summaries and fixed block layout | `format/src/{page_patch,statistics,ipc/canonical}.rs` | `RTDB.Erase.PageValues` and `shells/page-values.json` |
| P10 same-head read admission | `node/src/multi_serving.rs` `MultiServing::admit_read` | `shells/view-cache.json` `read admission selects the cut and checks erasure on the same head` |
| P11 event admission and captured masking | `fold/src/temporal/event_step.rs`, `query/src/{read_capture,context}.rs`, and `fold/src/erase_mask/lineage_erasures.rs` | `temporal`, `RTDB.Core.Temporal.EventAdmission`, and `shells/captured-erasure.json` |
| P11 captured erase order, including a same-time reinsert | `query/src/read_capture.rs` `admitted_erasures`, `context.rs` `mask`, and `fold/src/erase_mask/lineage_erasures.rs` `EraseMark::covers` | `RTDB.Core.Temporal.EventAdmission.hides_version_iff`, `versions_past_every_admitted_erase_remain_unmasked`, and `shells/captured-erasure.json` |
| P11 captured reference rows and differential trace | `fold/src/temporal/lib.rs`, `fold/src/temporal/repr/point_cell.rs`, and `temporal/tests/visibility.rs` | `RTDB.Core.Temporal.capturedAnswer`, `RTDB.Trace.Temporal`, and `verification/traces/temporal.tsv` |
| P11 ordered fold and table-qualified scan admission | `fold/src/temporal/{event_step,lib}.rs` and `query/src/read_capture.rs` `admitted_erasures` | `RTDB.Core.Temporal.fold_eq_rows`, `RTDB.Query.ReadAdmission`, and `RTDB.System.Default.ReadRepresentation` |
| P11 clipping after capture and held delivery | `fold/src/temporal/{event_step,lib}.rs`, `query/src/read_capture.rs`, and `node/src/multi_serving.rs` | `RTDB.Erase.Temporal.successor_exact`, `RTDB.System.Execution.clipped_old_cut_keeps_its_masked_answer`, and `RTDB.System.Assumptions.held_erasure_answer_exact_before_deadline` |
| P11 range rows under the captured mask | `fold/src/temporal/{event_step,lib}.rs`, `query/src/read_capture.rs`, with compaction and recovery preserving admitted winners | `RTDB.Repr.PointTrace`, `RTDB.Repr.Range.range_answer_factors` and `RTDB.Repr.Catalog` replay and range refinement |
| P11 retained change-feed masking | `session/src/{retained_changes.rs,retained_changes/feed.rs}` and `adapter/src/feed.rs` | `retained_change_history`, `RTDB.Read.Changes`, and `link_changes_erasure_masks` |
| P9 external-source ingest and erase-aware replay | `fold/src/meta/fold_meta/source.rs`, `tx/src/transact/{source,state}.rs`, `writer/src/multi/{ingest,pipeline}.rs`, `writer/src/source_ingest.rs`, and the PostgreSQL and Connect drivers | `RTDB.Writer.SourceIngest` and `shells/source-ingest.json` |
| P12 serving role dispatch | `node/src/{multi_serving.rs,serving.rs,serving/default.rs,database.rs}` and Flight's `v1` request paths | `shells/view-cache.json`, `shells/change-feed.json`, and the existing no-trim rule in `shells/default-writer.json` |
| P13 publication keyring leases | `unit-store/src/sealing/{keyrings,unit,unit_store}.rs` `PublicationKeys::{assign, renewed}`, `UnitKeyrings::lease`, `AssignedKeyring::current`, and the two sealing loops and retry paths | `RTDB.Erase.KeyringLease` and `shells/keyring-lease.json` |
| P14 bounded replay and confined residence | `writer/src/{replay.rs,domain.rs,multi.rs}` and `node/src/multi_serving.rs` `mirrored_head` | `shells/multi-replay.json`, `shells/view-cache.json`, and the P10 same-head rule |
| P15 predicate resolution and key spend | `writer/src/domain/{erase_predicate,erase_ledger}.rs`, `erasure/src/passes/{collector,erasure/plan,adapter_erase}.rs`, `writer/src/multi/{erase_predicate,erase_ledger}.rs`, `query/src/{scan,read_set}.rs`, and the typed range and scope-effect paths | `RTDB.Erase.Predicate`, the P5 typed-range laws, and `shells/predicate-erasure.json` |
| P15 recorded in-flight bounds | `fold/src/{erase_inflight,lineage_erasures}.rs`, `fold/src/fold_meta/erasure.rs`, `writer/src/multi/erasure.rs`, `erasure/src/passes/adapter_erase.rs`, and `node/src/multi_serving.rs` | `RTDB.Erase.Inflight` and `shells/predicate-erasure.json` |
| P16 exclusion and carried taint | `fold/src/catalog/publish.rs` `TableCat::revocation_carry` and `Life::revocation_admitted_in` | `catalog_publish` contracts on `output_excludes_revoked_group`, `exclusion_backed_by_plan`, and `revocation_carried` |
| P17 exclusion-aware custody index | `format/src/custody_index.rs` `any_excluding`, `with`, `join`, `filtered`, and the summary codec, with `fold/src/catalog/pages/tables.rs` and `maintenance/src/key_tables.rs` | `RTDB.Repr.Catalog.CustodyIndex.Exclusions` |
| P18 writer-owned scan for adapter erase retries | `erasure/src/passes/adapter_erase.rs` `erase_rows` and `AdapterErase::never_committed`, `writer/src/multi/erase_port.rs` `ErasureView::{erase_site, committed_since}` | `RTDB.Erase.AdapterRetry` `recorded_retry_requires_clear_scan`, `recorded_retry_past_scan_budget_expires`, `recorded_frame_blocks_execution`, and `shells/adapter-erase.json` |
| Erasure crate cutover and writer port | `node/src/multi_serving.rs`, `writer/src/multi.rs` and `erasure/src/passes/adapter_erase.rs` | `shells/adapter-erase.json` |
| P19 FoldMeta sub-fold steps, fork and restore | `index-meta/src/fold_meta/{custody,retention,lineage,definitions,source,erasure,fork_child,restore}.rs`, `fold/src/meta/format_floor.rs` and `fold/src/store_writer.rs` | `RTDB.Core.FoldMetaLaws`, `fold_format_floor`, and `shells/fold-subfolds.json` |
| P20 FoldMeta effect routing and refusal atomicity | `fold/src/meta/fold_meta.rs` `FoldMeta::{apply, apply_above, apply_effect}`, `Head::witness`, and `fold/src/meta/fold_meta/pins.rs` `Retention::expire_pins` | `RTDB.Core.FoldMetaDispatch` and `shells/fold-meta.json` |
| P21 page successors, audit and derived coverage | `erasure/src/passes/erasure{.rs,/patch.rs,/swap.rs,/plan.rs,/audit.rs}`, `writer/src/{multi/flush,domain/jobs}.rs`, `keys/src/keyrings.rs` and `unit-store/src/unit_store.rs`, and `erasure/src/passes/erasure/page_values.rs` and `format/src/publication.rs` | `RTDB.Erase.{PageSuccessors,DerivedCoverage}`, `shells/page-successors.json`, and the pinned Keyhome nearest-scope check |
| P21 incident paging for unfinished erases | `erasure/src/passes/erasure.rs` `erase_positions`, `still_owed`, `run_erasures` | `RTDB.Erase.DerivedCoverage` owed-position and paging laws, and `shells/page-successors.json` |
| Held row admission correspondence, retired at `6b28d62a2d` | `node/src/node/owned_rows.rs` and the owned row history API | Historical `system_time` mount and `shells/held-rows.json` at `6b28d62a2d^` |
| P22 terminal decision, replay, and disposal | `directory/src/registers/terminal.rs` `TerminalRecord` and `TerminalRegisters::drop_terminal`, `log/src/terminal.rs` `TerminalMemo::{encode, decode}` and `recorded`, `directory/src/log_ended.rs` `LogEnded::{checked, read}` | `RTDB.Serve.Terminal` and `shells/terminal-disposal.json` |
| P22 successor manifests, checked admission and ended recovery | `unit-store/src/crypt/lineage.rs`, `fold/src/{placed_roots,persisted/batch_times,persisted/read_set}.rs`, `cell/src/{agent,decide,lifecycle/terminal,lifecycle/terminal/order}.rs`, `store/src/directory/registers/terminal.rs`, and `log/src/terminal.rs` | `RTDB.Serve.TerminalSuccessor`, `shells/terminal-successor.json`, and the pinned Logkeeper `law/src/head.rs` `terminal_end` |
| P22 Heads and terminal cut time through park and cold restore | `writer/src/multi/{park,restore}.rs`, `log/src/{database_scope,scoped_head}.rs`, and `cell/src/{agent,head_evidence,lifecycle/terminal}.rs` | `RTDB.Serve.TerminalSuccessor` and `shells/terminal-successor.json` |
| P22 moved Heads cut time and source digest | `cell/src/lifecycle/pool_move.rs`, `log/src/{database_scope,scoped_head}.rs`, `cell/src/{agent,head_evidence}.rs` | `RTDB.Serve.TerminalSuccessor` adoption laws and `shells/terminal-successor.json` |
| Terminal split correspondence | `cell/src/lifecycle/terminal{.rs,/order.rs}`, `multi/src/{agent,lifecycle_api}.rs`, `fold/src/placed_roots.rs`, `store/src/directory/{log_ended.rs,registers/terminal.rs}`, and `adapter-server/src/protocol/validate.rs` | `RTDB.Serve.{TerminalSuccessor,Terminal,SealEvidence}` and `shells/{terminal-split,terminal-disposal,seal-evidence}.json` |
| Held access path correspondence, retired at `6b28d62a2d` | `node/src/node/owned_paths.rs` and the owned path API | Historical `system_time` mount and `shells/held-paths.json` at `6b28d62a2d^` |
| P23 ordered-index chain, structural replay, and erasure gate | `ordered-index/src/pack.rs` `PackSpan::decode`, `chain`, `PackPages::read`, `ordered-index/src/maintenance.rs` frontier, tail, replay and publication, and `ordered-index/src/tree.rs` `decode_opened_page` | `RTDB.Repr.OrderedPack` and `shells/ordered-packs.json` |
| P24 in-writer roll | `log/src/{seat,segment_log}.rs`, `writer/src/multi/{seat,fork,fresh,park,adapter_submit}.rs`, and the Logkeeper revision pinned by `rust/Cargo.lock` | `RTDB.Writer.SeatRoll`, `shells/seat-roll.json`, and `dependencies/logkeeper-seat-roll.json` |
| P25 replay, recovered writer admission and receipt identity after classic removal | `writer/src/{head,replay}.rs`, `writer/src/multi/{seat,flush,pipeline}.rs`, `fold/src/catalog/pages/{root,read}.rs`, and `log/src/segment_log/replay_order.rs` | `RTDB.Recovery.MultiBindings`, `shells/multi-replay.json`, and the restored `fold` area |
| W2b contiguous scan, replay overlap and erase retry absence | `log/src/segment_log/{scan,replay_order}.rs`, `tx/src/replay.rs` and `writer/src/multi/erase_port.rs` | `verification/verus/fold/journal_pages.rs`, `RTDB.Erase.AdapterRetry` and `shells/{multi-replay,adapter-erase,suspension}.json` |
| P26 ordinary Store order, exact replay and held effects (retired with Store v1 exit) | Store-only `tx/src/transact/{store_resolve,store_apply,store_clock}` and `fold-persisted/src/store` removed | Store-only Lean projections retired with the ordered-Store engine; row-winner visibility remains proved in `hosted_held_visible_rows` |
| P27 loss witnesses and final-retirement reachability | `types/src/lost_end.rs`, `unit-store/src/root_registry.rs`, `erasure/src/passes/collection.rs` and `cell/src/agent/disposal.rs` | `RTDB.Erase.LostRoots` and `shells/lost-roots.json` |
| P27 origin-scoped debt and resumed deregistration | `erasure/src/passes/collection.rs` `discharge_before_disposal`, `refuse_while_owed`, `release_lost`, and `finish_disposal` | `RTDB.Erase.LostRoots` uses the nonfinal rule from `RTDB.Erase.CustodyDestroy`, and `shells/lost-roots.json` binds the marked retry |
| P29 roll and parked-checkpoint continuity | `log/src/segment_continuity.rs` `SegmentGenesis::continuation_of`, `fold/src/placed_roots/recovery.rs`, `cell/src/{seal_history,lifecycle/quarantine,pool_watch}.rs`, `adapter-server/src/heads/route/pool_watch.rs` and the pinned Logkeeper fence, checkpoint and reseal contracts | `RTDB.Serve.SealEvidence`, `shells/seal-evidence.json` and `dependencies/logkeeper-segment-continuity.json` |
| P29 exact or covering evidence | `adapter-server/src/protocol/{validate,flight}.rs` | `RTDB.Serve.SealEvidence` and `shells/seal-evidence.json` |
| P29 signed path and equivocation | `types/src/writer_seal.rs` `BatchEnd::reaches` and `VerifiedSeal::equivocates_with`, `cell/src/pool_watch.rs` `seal_step`, and the pinned Logkeeper `BatchSeal` contract | `RTDB.Serve.SealEvidence` path extension and equivocation laws and `shells/seal-evidence.json` |
| H3/H5 sealed log frames, checked opening and puncture | `types/src/frame_header.rs`, `keys/src/{record_payload,keyrings,unit}.rs`, `writer/src/{record_protection,multi/cut_evidence}.rs`, `log/src/{segment_log,segment_log/commitment}.rs`, `tx/src/log_entry.rs`, `format/src/data.rs`, `erasure/src/passes/erasure/page_values.rs`, and the pinned Logkeeper and Keyhome code | `RTDB.Log.FrameCommitment`, `shells/frame-commitment.json` and `dependencies/logkeeper-frame-commitment.json` |
| H3/H5 filtered birth privacy and split digests | `types/src/{frame_header,sealed_frame,seal_pack}.rs`, `keys/src/record_payload.rs`, `writer/src/domain.rs`, `log/src/{segment_log/commitment,scoped_head}.rs`, `cell/src/{head_access,lifecycle/terminal,lifecycle/terminal/order}.rs`, `adapter-server/src/{heads/route,heads/route/pool_watch,lifecycle/hosted,protocol/seal_evidence}.rs`, and the pinned Logkeeper split codec | `RTDB.Log.FrameCommitment`, `RTDB.Serve.{Terminal,TerminalSuccessor}`, `shells/{frame-commitment,fork-filter-opening,terminal-split,terminal-disposal}.json` and `dependencies/logkeeper-split-digests.json` |
| SUBSALT-HIDING domain-separated sub-salts for restore and fork-filter openings | `log/src/frame_header.rs` `restore_open_salt`, `restore_digest`; `history/src/lineage.rs` `fork_filter_salt`, `fork_filter_digest`; `unit-store/src/record_payload.rs` `RecordPayload::{restore_open_salt, restore_digest, restored_opening, fork_filter_salt, fork_filter_opening}`, `RecordKeys::{open_staged_raw, open_staged, seal_fork_birth}` | `RTDB.Log.FrameCommitment` `Separated`, `every_keyless_opening_carries_its_domain_sub_salt`, `no_keyless_opening_carries_the_record_salt`, `restore_and_fork_filter_sub_salts_are_separated`, `restore_and_fork_filter_digests_are_separated`, `a_v1_filter_digest_verifies_no_opening`, `an_opening_with_the_record_salt_does_not_verify`, `recovering_the_record_salt_from_an_opening_inverts_its_sub_salt`, and `shells/frame-commitment.json` |
| RESTORE-OPEN keyless `Restored` opening through `FrameHeader.restore_digest` | `log/src/frame_header.rs` `RestoredControlFields::{valid, encode_canonical, decode_canonical}`, `RestoredRecordOpening::{from_plaintext, verifies}`, `restore_digest_from_plaintext`; `tx/src/log_entry.rs` `restored_control_fields`, `agrees_with_header`; `format/src/log_record/restore.rs` `restore_cap_time_micros`; `writer/src/{record_protection,multi/reclaim,multi/restore,multi/cut_evidence}.rs`; `reclaim/src/collection/placed.rs` `Clip::excludes_from_puncture`; `adapter-server/src/protocol/seal_evidence.rs` `verify_restored_opening` | `RTDB.Log.FrameCommitment` `decoding_the_canonical_encoding_of_valid_fields_returns_them`, `a_decoded_restore_plaintext_is_exactly_its_canonical_encoding`, `trailing_tokens_never_decode`, `a_verified_restore_opening_determines_its_fields`, `the_opened_restore_time_is_the_heads_cap_time`, `a_released_restore_record_carries_the_recomputed_digest`, `a_mismatched_restore_digest_is_a_writer_fault`, `a_restored_record_is_never_punctured`, and `shells/frame-commitment.json` |
| P29 kept receipts and original submit evidence | `writer/src/multi/{adapter_submit,cut_evidence}.rs`, `unit-store/src/{receipt_seals,seal_archive}.rs`, `erasure/src/passes/{adapter_erase,erase_progress,collection}.rs`, and `cell/src/lifecycle.rs` | `RTDB.Serve.SealEvidence` original receipt position and persisted evidence laws and `shells/seal-evidence.json` |
| P29 restorable floor and annex-bound reclamation | `log/src/{restorable_floor,database_scope,scoped_head,head_feed}.rs`, `writer/src/{domain,multi/flush}.rs`, `erasure/src/passes/{collection,collection/root_objects}.rs`, `fold/src/placed_roots.rs`, `unit-store/src/seal_archive.rs`, and `cell/src/head_evidence.rs` | `RTDB.Serve.RestorableFloor`, `shells/restorable-floor.json`, and `dependencies/logkeeper-restorable-floor.json` |
| P29 inherited floor and FORMAT 141 rewind | `cell/src/{head_evidence,lifecycle/restore}.rs`, `adapter-server/src/{heads,protocol/validate}.rs`, `writer/src/multi/{fork,restore}.rs`, `types/src/{applied_cut,sealed_frame}.rs`, `tx/src/replay.rs`, `fold/src/meta/fold_meta/restore.rs`, and `format/src/log_record/wire.rs` | `RTDB.Serve.InheritedRestore`, `RTDB.Core.FoldMetaLaws`, and `shells/inherited-restore.json` |
| P29 FORMAT 143 pool adoption, scoped inherited proof and archive eligibility | `log/src/{database_scope,scoped_head}.rs`, `cell/src/{lifecycle,lifecycle/pool_move,head_evidence}.rs`, `writer/src/multi/{restore,cut_evidence}.rs`, `unit-store/src/seal_archive.rs`, and `erasure/src/passes/collection.rs` | `RTDB.Serve.{InheritedRestore,RestorableFloor}`, `RTDB.Erase.ReverseBirth`, and `shells/{terminal-successor,inherited-restore,restorable-floor,reverse-birth}.json` |
| P29 original and competing terminal recovery | `cell/src/lifecycle/terminal/order.rs` `settle_sealed`, `multi/src/control.rs`, and `adapter-server/src/protocol/anomaly.rs` | `RTDB.Serve.SealEvidence` recovery laws and `shells/seal-evidence.json` |
| H6 parked fence provenance and terminal settlement | `cell/src/lifecycle/terminal/order.rs` `keep_seal` and `fence_matches`, `types/src/fence_backed.rs`, and the pinned Logkeeper `Checkpoint::verify_evidence`, `FenceCertificate::admits_for` and `law::fence_end` | `RTDB.Serve.SealEvidence` terminal recovery and trusted quorum laws, and `shells/seal-evidence.json` |
| P29 clause (5) terminal and parked evidence | `adapter-server/src/protocol/{validate,seal_evidence}.rs`, `cell/src/lifecycle/terminal/order.rs` `terminal_evidence`, `store/src/directory/registers/terminal.rs`, `rust/proto/rtdb.data.v1.proto`, and `rust/proto/rtdb.cell.v1.proto` | `RTDB.Serve.SealEvidence` offline binding, Exact projection and retained-register replay; `shells/seal-evidence.json` |
| SEALREC-v1 public terminal replay and original scope | `cell/src/lifecycle_directory/serve.rs` `terminal`, `adapter-server/src/lifecycle/hosted.rs` `terminal_reply`, `cell/src/lifecycle/terminal{.rs,/order.rs}`, and `store/src/directory/registers/terminal.rs` `ScopedTerminalRecord` | `RTDB.Serve.Terminal` scoped routing, `RTDB.Serve.SealEvidence` matching receipt replay, and `shells/{seal-evidence,terminal-split}.json` |
| P30 recorded drop deadline and disposal judgement, including an unreadable register | `cell/src/{lifecycle/drop,lifecycle/create,timers}.rs`, `directory/src/registers/dropped.rs`, `multi/src/{lifecycle_api,agent}.rs`, and `erasure/src/passes/{collector,erasure}.rs` | `RTDB.Serve.DropDeadline` and `shells/drop-deadline.json` |
| P31 funded clocks and placed session claims | `tx/src/{system_time,decision_clock,transact/decide,transact/funding,transact/funding/appointment}.rs`, `node/src/sql_write.rs` and `fold/src/temporal/event_step.rs` | `system_time`, `temporal_admission`, `RTDB.Writer.SessionClaim`, `shells/funded-clock-range.json` and the placed-writer replay mutation |
| P32 durable retirement ordering and finished disposal | `writer/src/domain.rs`, `erasure/src/passes/{collector,collection,erasure/plan}.rs` and `cell/src/{lifecycle/create,decide}.rs` | `RTDB.Erase.DisposalTombstone` and `shells/disposal-tombstone.json` |
| P32 child unlink, released predecessor retry and timer | `writer/src/domain.rs`, `erasure/src/passes/collection.rs` and `cell/src/agent/disposal.rs` | `RTDB.Erase.DisposalTombstone` and `shells/disposal-tombstone.json` |
| Placed disposal authorization and effects | `reclaim/src/collection/disposal.rs`, `erasure/src/passes/{collector,collection}.rs` and `store/src/directory/log_ended.rs` | `RTDB.Erase.DisposalTombstone` and `shells/disposal-tombstone.json` |
| Placed collection reach check and effects | `reclaim/src/collection.rs`, `erasure/src/passes/{collection,erasure/plan}.rs` and `unit-store/src/crypt/lineage.rs` | `RTDB.Erase.ReverseBirth` and `shells/reverse-birth.json` |
| Placed erase receipt position, ledger decision, retirement deadline and masking retry | `reclaim/src/erase/{arm,receipt,rotation,inherit}.rs`, `writer/src/multi/{erase_ledger,erasure,reclaim}.rs` and `tx/src/transact/erase_apply.rs` | `RTDB.Erase.Receipts` and `shells/placed-erase-receipt.json` |
| Recovered `EraseRecorded` re-drives key publication and the masking mark | `writer/src/multi/{erase_ledger,reclaim}.rs` (`ensure_pending_ledger_entry`, `publish_and_mark_ledger_entry`, `finish_pending_erasure`), `reclaim/src/erase/arm.rs` (`ledger_entry`, `admit_erase_recorded`) and `tx/src/transact/erase_apply.rs` | `RTDB.Erase.Receipts` (`recovery_after_a_stop_before_the_mark_raises_it`, `a_reader_of_an_earlier_cut_masks_a_recovered_erase`, `bypassing_recovery_acknowledges_an_unmasked_erase`) and `shells/placed-erase-receipt.json` |
| Placed collection evidence: removal only under recorded disposal or known coverage at the newest root's anchor | `erasure/src/passes/collection.rs` (`collection_evidence`, `CollectionEvidence::permits_removal`, retirement, orphan and disposal sweeps), `erasure/src/passes/collection/root_objects.rs` and `reclaim/src/collection/placed.rs` (`PlacedHistory::{collection,covers_replica,names_object}`) | `RTDB.Reclaim.PlacedCollection` and `shells/placed-collection-evidence.json` |
| Authenticated reclaim range certification: contiguous range lookup, kept in-range edges, unknown across a gap, and intake at the exact cut | `reclaim/src/ledger/history.rs` (`covered`, `insert_range`, `AtCut`), `reclaim/src/ledger/authenticated.rs` (`read`, `certified_edges`, `grant`, `grant_replica_trim`, `grant_source_trim`, `commit_erasure_clip`, `plan_disposal`) and `reclaim/src/erase/disposal.rs` (`intake_complete`, `plan_disposal_in_ledger`, `authorize_disposal`) | `RTDB.Reclaim.CertifiedRanges` and `shells/reclaim-range-certification.json` |
| Placed reclaim certification: single-write evidence, arm, clip, puncture, parked checkpoint, page rewrite and terminal disposal | `reclaim/src/collection/placed.rs` (`insert`, `PlacedHistory::{arm,clip,authorizes_ledger_entry}`, `PlacedReclaim::{change,record_readback,record_checkpoint,record_applied,authorize_clip,authorize_disposal}`, `Clip::permits_puncture`), `writer/src/multi/{reclaim,cut_evidence}.rs`, `erasure/src/passes/{erasure,collector}.rs` | `RTDB.Reclaim.PlacedCertification` and `shells/placed-reclaim-certification.json`; the loss disposal order is a question in `PROOF-TASKS.md` |
| Fork discard retirement fence: birth and unborn retirement exclude each other, the unborn end needs its own receipt, and unborn disposal resolves before retirement and tombstone | `cell/src/lifecycle/fork_discard.rs`, `store/src/directory/log_ended.rs` (`retired_unborn`), `erasure/src/passes/erasure/plan.rs` (`resolve_before_disposal`, `resolve_ended`), `reclaim/src/collection/disposal.rs` and pinned Logkeeper `src/log/heads.rs` (`birth`, `retire_unborn`), `contract/src/head.rs` (`RetireUnborn::receipt`) | `RTDB.Erase.ForkDiscardFence`, `shells/fork-discard-fence.json` and `dependencies/logkeeper-unborn-retirement.json` |
| Bound placed reclaim register: monotone fold watermark below the committed floor, survivors unchanged, arms folded, clip prefix and settlement order | `reclaim/src/collection/placed.rs` (`PlacedHistory::fold`, `PlacedReclaim::{complete_clip,fold_confirmed_floor}`), `writer/src/multi/{cut_evidence,flush,reclaim,writer}.rs` and `erasure/src/passes/collection.rs` | `RTDB.Reclaim.PlacedRegister` and `shells/placed-reclaim-register.json`; a fork child's register holds only its own positions above the birth edge, and inherited positions are its parent's (`a_fork_child_clip_punctures_its_own_prefix`, `an_inherited_position_is_outside_the_child_register`, `an_inherited_position_is_the_parents`) |
| Saturating adapter counters: wide-headroom delta, 64-bit fit, predecessor eligibility, forward crossing and recorded results | `tx/src/adapter.rs` (`effective_delta`, `materialize`) and `tx/src/adapter/frame.rs` (`SubmitFrame`) | `RTDB.Core.Resolve` (`saturatingDelta`, `saturating_delta_fits_int64`, `runProgramWithResults`, `run_program_with_results_refines`, `the_eligibility_read_is_the_original_state`, `a_saturating_add_records_its_result_from_the_evolving_state`, `a_crossing_moves_the_counter_forward`, `results_follow_program_order`, `replay_recovers_the_committed_outcomes`), `RTDB.Core.Controls` and `shells/saturating-adds.json` |
| Reserved shard records: append refuses every shard record but `Place` and `Adopted` before reserving, and replay folds exactly `Place`, `Prepare`, `Stream` and `VersionLease` globally | `writer/src/multi/writer.rs` (`reserve_control`, `append_group`) and `tx/src/replay.rs` (`fold_global`, `stage_2_effect`, `Committed::apply`) | `RTDB.Writer.ShardRecords` and `shells/shard-records.json` |
| `grant_aligned_is_reserve`: home's aligned grant at N = 1 is today's reservation; a batch's versions are contiguous by `Slots::count` and aligned to their log positions, its times strictly increase from its maximum floor; `took`, a control record's `reserve` and every `resume` keep `last + 1 ≤ next + d`; a grant above the next log position is refused; the grant's predecessor is the decision's `view.cut`, so a granted decision stages the cut it staged alone | `writer/src/multi/sequencer.rs` (`Sequencer::{grant, grant_on, took, resume}`, `Grant`, `GrantRequest::observed`, `Slots`, `observed_at`, `GlobalGate::ceiling`), `writer/src/multi.rs` (`Speculation::{reserve, grant, took}`), `writer/src/multi/writer.rs` (`resolve_at_next`, `decide_terminal`, `recover_writer`, `begin_write_recovery`, `install_writer`), `writer/src/multi/funded.rs`, `writer/src/speculation.rs` (`SpeculativeHead::{predecessor, speculative}`), `fold-persisted/src/{read,head}.rs`, `tx/src/transact/{state,db_writer,decide}.rs` | `RTDB.Writer.Sequencer` (`grant_aligned_is_reserve`, `a_batch_takes_contiguous_versions_and_increasing_times_from_its_maximum_floor`, `took_realigns`, `a_control_record_keeps_the_precondition`, `a_resume_realigns`, `a_grant_above_the_next_log_position_is_refused`, `a_refuse_without_resume_is_misaligned`, `the_owner_has_no_ceiling`, `the_predecessor_is_the_view_cut`, `a_granted_decision_stages_the_cut_it_staged_alone`) and `shells/funded-clock-range.json` |
| Placed rows are keyed alike by the decision and by staging: a put and a delete by `_id` are read and staged at one iid under one class, a delete by `_id` alone of a column-placed table is refused, a record places a table before its rows, and at N = 1 both are `TableIids::of` | `tx/src/transact/candidate.rs` (`placement`, `key_placed`, `place`, `write`, `delete_at`, `erase`), `tx/src/transact/db_writer.rs` (`Reads::{note_keyed, entity_iid}`, `stage_over`), `fold-persisted/src/live/transaction.rs` (`row_iid`, `TransactionBuffer::{placement, row_iid, put, delete, declare_placement}`) and `fold-persisted/src/snapshot/snapshot.rs` | `RTDB.Writer.PlacedKeys` (`a_put_is_read_and_staged_at_one_iid`, `a_delete_by_id_is_read_and_staged_at_one_iid`, `a_delete_by_id_alone_of_a_column_placed_table_is_refused`, `at_home_both_are_table_iids_of`, `a_record_places_a_table_before_its_rows`) and `shells/placed-row-keys.json` |
| A TTL put to a column-placed table deletes its row at the placed iid: the delete `write` splits off at the expiry is `DeletePlaced` at the decision's `entity_iid`, which stages where the put staged; a home table's and an id-placed table's stay `Delete` by `_id` | `tx/src/transact/candidate.rs` (`Candidate::write`, `key_placed`), `tx/src/transact/db_writer.rs` (`Reads::entity_iid`, `stage_over`) | `RTDB.Writer.PlacedKeys` (`ttlDelete`, `a_ttl_delete_is_staged_where_its_put_was`, `a_ttl_delete_by_id_is_today_s_unless_placed_by_a_column`) and `shells/placed-row-keys.json` |
| Anchored receipts are read where they are written: the decision reads a request's receipt at the iid staging writes its row under, for every anchor; the anchor is recovered from the canonical request alone, so replay keys the row as the leader did; at `Home` both are today's `receipt_id` and `TableIids::of`, and the canonical bytes are unchanged | `tx/src/transact.rs` (`ANCHOR_CANONICAL`, `split_anchor`, `canonical_request`, `decode_canonical_request`, `CanonicalRequest::anchor`, `ResolvedTransact::anchor`), `tx/src/transact/encoding.rs`, `tx/src/transact/db_writer.rs` (`ReceiptRow::{id, cells, from_cells, append}`, `Reads::receipt_at`, `stage_over`), `tx/src/transact/receipts.rs` (`StoredReceipt::{of, row}`), `tx/src/transact/{decide,state}.rs`, `fold-core/src/temporal/time_map.rs` (`anchored_receipt_id`, `receipt_anchor`), `fold-persisted/src/persisted/read_set.rs` (`ReadKey::Receipt`), `keys/src/lineage.rs` (`TableIids::at`) | `RTDB.Writer.AnchoredReceipts` (`an_anchored_request_splits_at_its_place`, `a_home_request_splits_as_home`, `a_record_s_anchor_is_its_request_s`, `the_canonical_bytes_separate_anchors`, `an_id_names_its_anchor`, `a_receipt_is_read_where_it_is_written`, `a_logged_request_s_receipt_is_read_where_it_is_written`, `at_home_it_is_today_s_receipt`) and `shells/anchored-receipts.json` |
| SHARD-v1 F1 image completeness against a root's frontier: every bound is a version, offset-invariant in aligned mode, and the position theorem is the `d = 0` instance | `fold-persisted/src/pages/pages/tables.rs` (`TableTries::image_complete`), `fold-persisted/src/pages/pages.rs` (`FoldImage::frontier`), `budget/src/kernel.rs` (`RootPublish`), `writer/src/multi/flush.rs` (`park_as`, `publish_catalog`) and `maintenance/src/job.rs` (`available_jobs_erasing`) | `RTDB.Repr.Flush` (`imageComplete`, `announce_image_covers_prefix`, `image_complete_is_offset_invariant`, `announce_image_covers_prefix_at_positions`, `a_frontier_above_its_position_is_the_bound`) and `shells/image-frontier.json` |
| SHARD-v1 F6 `image_complete` per shard root: a shard root's frontier is its root-of-roots entry's; an exact read at `v` from every listed shard's newest root serving `v`, complete against its own frontier, plus its stream in `(frontier, v]`, sees exactly the versions at or below `v`, each from the shard owning it; with one shard it is F1's theorem | `fold-persisted/src/pages/pages/shards.rs` (`ShardRoot::serves_exact_read`, `exact_read_root`), `fold-persisted/src/pages/pages.rs` (`FoldImage::{frontier, with_frontier}`, `BoundedCatalog::{frontier, with_frontier}`), `format/src/envelope/chained.rs` (`CheckpointPublish.frontier`), `writer/src/multi/shard/catalog_flush.rs` (`flush_shard`), `writer/src/multi/shard/exact.rs` (`plan_exact`), `tx/src/replay.rs` (`StreamIndex::frames_in`), `fold-persisted/src/pages/pages/tables.rs` (`image_complete`) | `RTDB.Repr.ShardImage` (`a_shard_root_s_frontier_is_its_entry_s`, `a_recorded_frontier_differs_from_its_position`, `the_read_root_serves_the_read`, `a_part_is_its_stream_through_the_read`, `an_exact_read_sees_every_version_at_or_below_it`, `each_version_is_read_from_its_owner`, `a_root_above_the_read_reads_above_it`, `a_dropped_shard_s_versions_are_missed`, `judging_a_shard_against_its_position_fails`, `with_one_shard_it_is_the_image_theorem`) and `shells/shard-image.json` |
| SHARD-v1 F3 a frame's payload opens only at its version-line address: the keyring unit name is injective over `(database, stream, version, ordinal)` and independent of the Lsn; seal, open and puncture name one unit from the header's coordinates at the frame's position; a fork birth's staged filter and record share the unit at `FrameAddress::birth(at)` | `log/src/frame_header.rs` (`FrameCoordinates::{version, address}`, `FrameAddress::birth`, `FrameHeader::{coordinates, address}`), `unit-store/src/record_payload.rs` (`record_object`, `RecordKeys::{seal, open, puncture, stage_fork_filter, open_staged_fork_filter, seal_fork_birth}`), `writer/src/record_protection.rs` (`LogRecordProtection::{seal, open_payload, puncture}`), `writer/src/domain.rs`, `tx/src/log_entry.rs` | `RTDB.Log.FrameAddress` (`the_unit_name_is_injective`, `an_address_is_at_its_position_plus_the_offset`, `the_name_does_not_depend_on_the_log_position`, `seal_open_and_puncture_name_one_unit`, `a_fork_birth_s_filter_and_record_share_a_unit`, `a_position_name_misses_the_address_under_an_offset`, `an_open_ignoring_the_offset_names_another_unit`, `a_name_without_the_stream_is_not_injective`, `a_name_without_the_ordinal_is_not_injective`), `shells/frame-address.json`, and the address-restated laws of `shells/frame-commitment.json` and `shells/fork-filter-opening.json` |
| SHARD-v1 F1 `accepts_erase_position` compares versions, and the A40 split-stream form agrees with it on an aligned map | `fold-core/src/publish_step.rs` (`accepts_erase_position`, specs `erase_position_matches`, `erase_position_matches_split`), `fold-persisted/src/pages/pages.rs` (`BoundedCatalog::step`) and `tx/src/replay.rs` (`step_catalog`) | `verification/verus/catalog_publish/laws.rs`, `RTDB.Repr.Catalog.Bounded` (`the_split_form_agrees_on_an_aligned_map`, `the_split_stream_form_reads_the_erase_record`, `the_forms_coincide_at_offset_zero`) and link area `catalog_publish` (`link_erase_position_matches_split`) |
| SHARD-v1 F1 `expected_readiness` reads the head as its frontier, `stream.version(head)` | `fold-core/src/ready.rs` (`readiness`, specs `expected_readiness`, `expected_readiness_at_log_head`) | `verification/verus/fold/laws.rs` (`readiness_at_offset_zero_is_the_existing_statement`, `a_reader_at_the_head_frontier_is_fresh`, `the_raw_log_head_regresses_a_fresh_reader`) and `RTDB.Recovery.Readiness` (`readinessAtLogHead`) |
| SHARD-v1 F1 `may_acknowledge` names one coordinate: log positions, with the version form refusing a version with no record | `fold-core/src/ack.rs` (`may_acknowledge`, specs `acknowledges`, `aligned_lsn`, `acknowledges_version`) | `verification/verus/fold/laws.rs` (`acknowledgement_at_offset_zero_is_the_existing_spec`, `a_version_without_a_record_is_refused`, `mixing_a_version_with_a_log_position_refuses_a_durable_record`) and `RTDB.Read.Ack` (`mayAcknowledgeVersion`) |
| Reverse birth-root reachability and retained birth evidence | `erasure/src/passes/{collection,erasure/plan}.rs`, `fold/src/placed_roots.rs`, `unit-store/src/{crypt/lineage,seal_archive}.rs`, and `writer/src/multi/{cut_evidence,flush}.rs` | `RTDB.Erase.ReverseBirth` and `shells/{reverse-birth,disposal-tombstone}.json` |
| Two-phase leaf birth-reference release | `reclaim/src/collection.rs` `BirthReleaseCheck::ready`, `kept_covered_by_birth`, and `erasure/src/passes/collection.rs` `collect_disposal`, `certified_leaf_birth_release` | `RTDB.Erase.ReverseBirth` `a_birth_release_is_ready_iff_a_certified_leaf_without_holds_or_registry_has_its_birth`, `a_disposal_sweeps_only_after_phase_one_drains_or_a_covered_leaf_birth_release`, `a_released_leaf_keeps_no_object_only_the_child_reached`, `a_shared_object_stays_in_the_owner_catalog_after_the_birth_is_forgotten`, and `shells/reverse-birth.json` |
| P33 Store apply input and effect selection | `tx/src/transact/{store_apply,store_resolve}.rs` `StoreApplyInput` and `decide_store_apply` | `store_append_application` provider and refusal laws |
| Trie sort, grouping and split after lint cleanup | `trie/src/{leaf_sort_step,partition_step,leaf_split_step}.rs` | `trie_leaf_merge` and `iid_partition` |
| Held-row proof candidate construction | `fold/src/meta/visibility/winner.rs` `event_candidate` and `first_at` | `hosted_held_visible_rows` `original_at_held_cut` |
| Placed append witness and strict settlement cutoff | `log/src/segment_log.rs`, `writer/src/{multi/pipeline,multi/timed_store,replay}.rs` and `tx/src/transact/state.rs` | `RTDB.Writer.AppendWitness`, `shells/append-witness.json`, and the retained Store publication guard in `store_append_application` |
| P35 suspension transitions, writer admission, and verified erasure prefixes | `directory/src/registers/suspension.rs`, `cell/src/{lifecycle.rs,lifecycle/{wake,handoff,suspend}.rs}`, `writer/src/multi/{pipeline,suspension}.rs`, `tx/src/transact.rs`, and `adapter-server/src/adapter.rs` | `RTDB.Writer.Suspension` and `shells/suspension.json` |
| P35 pinned cold restore, obligations, and two park scans | `cell/src/lifecycle/{restore,suspend}.rs`, `writer/src/multi/{restore,flush,suspension}.rs`, and `tx/src/transact.rs` | `RTDB.Writer.Suspension.both_park_reads_extend_the_verified_prefix` and `shells/suspension.json` |
| P35 rolled-segment release and breach recording | `cell/src/lifecycle.rs`, `directory/src/registers/suspension.rs`, `writer/src/multi/{suspension,flush}.rs`, and `log/src/segment_log.rs` | `RTDB.Writer.Suspension` release and recorded-breach laws and `shells/suspension.json` |
| P35 contiguous suspension scans and release | `cell/src/lifecycle.rs` `read_recorded` and `record_reading`, `writer/src/multi/suspension.rs` `read_suspended`, and `store/src/directory/registers/suspension.rs` | `RTDB.Writer.Suspension` fence, gap, retry, and release laws and `shells/suspension.json` |
| P35 route scope, retry and observed epoch retirement | `adapter-server/src/adapter.rs`, `cell/src/lifecycle_directory/serve.rs`, `cell/src/lifecycle/{suspend,wake,handoff}.rs`, and `cell/src/lifecycle/terminal/order.rs` | `RTDB.Writer.Suspension` route and retirement laws and `shells/suspension.json` |
| Scoped delivery under the segment head lease | `log/src/seat.rs`, `writer/src/multi/{suspension,park}.rs`, `cell/src/lifecycle.rs`, `adapter-server/src/adapter.rs`, and the pinned Logkeeper keeper append/fence laws | `RTDB.Serve.ScopedDelivery` and `shells/{scoped-delivery,seat-roll,suspension}.json` |
| Installed table retirement after FORMAT 96 | `format/src/envelope/chained.rs` refuses field 10, and `fold/src/catalog/pages.rs` installs retirement directly in the differential fixture | `RTDB.Repr.Catalog` lifetime and checkpoint laws, `RTDB.Repr.Exec` catalog observations, and `RTDB.System.Execution.CatalogReceipts` |
| Pass E-assign: a deadline-free row or catalog write proposes the next log position of the active stream and takes a time at least the witnessed upper bound and after the speculative predecessor | `tx/src/time.rs` `assign` over `system_time::assign`, `tx/src/transact/pipeline.rs` `TransactPipeline::{predecessor, assign_witnessed_time}`, `writer/src/multi.rs` `Speculation::{grant_witnessed, took}`, `writer/src/multi/writer.rs` `WriteView::write_witness`, `Writes::{decide_one, decide_group}` | `system_time` `a_witnessed_time_is_the_least_time_at_the_witness_and_after_the_predecessor`, `a_witness_behind_the_speculative_predecessor_steps_one_past_it`, and `shells/witnessed-assignment.json` |
| Pass E-window: `lo < not_before` answers the non-terminal `rtdb/window-pending` (`Busy`, `retry_after = not_before − lo`) with no log position, no staging and no receipt; a committed write has `t ≥ hi ≥ lo ≥ not_before`; a matching durable receipt answers before the window and a different body conflicts only against a durable receipt | `tx/src/decide.rs` `check_not_before`, `window_pending`, `dispatch_request`; `tx/src/transact/decide.rs` `decide_request`; `writer/src/speculation.rs` `SpeculativeHead::{decide_kernel, stage_resolved, stage_decided}`; `writer/src/multi.rs` `Speculation::{grant_witnessed_timed, took}`; `writer/src/multi/writer.rs` `WriteView::{retry_receipt, write_witness}`, `Writes::{decide_one, decide_group}`, `plan` | `RTDB.Writer.Window` (laws and `Controls` ablations), `system_time` `a_write_admitted_at_its_window_is_never_before_not_before`, and `shells/window-pending.json` |
| Pass C4: conditional own-tag advertisement, terminal `Displaced` only on a conflicting write with a park-all drain bounded by its deadline, and three-valued `Live \| Absent \| Unknown` pool liveness | `cell/src/membership/agent.rs` `MembershipConfig::new`, `MembershipAgent::{renew_once, run}`, `cell/src/membership/pool.rs` `PoolMembership::{install, fresh_snapshot, by_writer_key, by_node}` | `RTDB.Cell.Membership` (laws and `Controls` ablations) and `shells/membership.json` |
| Pass C1: `Standing::step` is total over `Live` and refuses every event on `Ended`; only an `End` seal ends; a quarantine blocks a terminal seal and a resume and is lifted only by its clearance; while suspended no idle seat is held, the parked head moves only by an erase, a floor raise or a pool move, the identity is kept, and erase and resume CAS on `expected_head`, returning the current head, version and identity on a mismatch | `cell/src/standing.rs` `Standing::step`, `Service::requires_idle_parked`; `cell/src/lifecycle/acts.rs` `LifecycleActs::{suspend, resume}` | `RTDB.Cell.Standing` (laws and `Controls` ablations) and `shells/standing.json` |
| Pass C2: a stored due report never falls below what the committed head owes: version-first `ReportPosition` with `Cover < Sealed(lsn)`, the bracketed `SealPlan` cover `standing ⊔ exact` before the seal and the exact report after it, equal covers joined toward firing (lower source cursor, earlier instant, `Superseded` over `AtEnd`); `AtEnd` fires only at `End{Dropped}` and no lease release wakes; a serving head owes no `Source`; row deadlines are deferred while suspended and fire once after resume | `writer/src/due.rs` `ReportStage`, `ReportPosition`, `Release::join`, `DuePurpose::join`, `DueSet::apply_report`, `derive`; `cell/src/lifecycle/acts.rs` `SealPlan`, `LifecycleActs::execute_seal_plan`; `cell/src/due_runner.rs` `DueRunner::{apply_report, fire_purpose, sample_source_entry, record_failure}`, `DueRunnerConfig::new` | `RTDB.Due.Report` (laws and `Controls` ablations) and `shells/due-report.json` |
| SHARD-v1 V6: an idle shard records home's restore. Every shard folding home's `Restored{position, cap}` at `at` holds the mark `(position, cap, at)`, in place or replica only, with home's eviction past `MAX_RESTORES` and kept names; `check_not_undone` refuses alike; the next restore chains to `at`; the replica keeps its rows, fork caps and pins | `fold-persisted/src/meta/fold_meta/restore.rs` `FoldMeta::{restored, restored_global_replica, check_not_undone}`, `Lineage::{undone_restore, last_restore_marker}`; `fold-persisted/src/head.rs` `HeadState::restored_shard` | `RTDB.Multi.ShardRestore` (laws and `Controls` ablations) and `shells/shard-restore.json` |
| SHARD-v1 V6: global records stamped at home's version on every shard. A global effect takes home's `(vg, time)`, the shard's cut is unchanged, a lookup at the head reads every folded effect and one at any other basis reads exactly the effects at or below it; at N = 1 the global fold is `apply` | `fold-persisted/src/meta/fold_meta.rs` `FoldMeta::{apply_global, lookup_basis, table}`, `fold_meta/view.rs`, `fold_meta/custody.rs`, `read.rs`, `fold_meta/restore.rs` `restored_global_replica`; `tx/src/transact/state.rs`, `writer/src/speculation.rs` `fold_global`; `tx/src/replay.rs` `Committed::fold_global_effects`; `writer/src/multi/shard/exact.rs` `fold_table_free_meta`; `writer/src/multi/shard/writer.rs` `ShardWriter::apply_global` | `RTDB.Multi.GlobalStamp` (laws and `Controls` ablations) and `shells/global-stamp.json` |
| SHARD-v1 stage 2 and §0/§8 split: an aligned home replay turns multiplexed at the first frame only a multiplexed log holds (another stream's frame, a split's `Place` or `Adopted`, a cross-shard record, `Prepare`, `Stream`, `VersionLease`), recording the applied prefix at its aligned versions, and then reads as a replay opened multiplexed; a root of roots or an own stream opens multiplexed; at N = 1 nothing switches; every shard writer folds the stage-2 records home ships; a replay folds a keeper witness only below `multiplexed_from` (the switching frame, or the log's start when opened multiplexed), so a follower from a pre-split root folds the witnesses the writers folded | `tx/src/replay.rs` `multiplexes`, `stage_2`, `cross_shard`, `Committed::{open, make_resident, begin_multiplexed, read_multiplexed, read_multiplexed_if_sharded, apply}`, the field `multiplexed_from`; `writer/src/multi/shard/home.rs` `ships_to_shards`, `TimedGlobals::step`; `writer/src/multi/shard/topology.rs` `global_records`; `writer/src/multi/shard/writer.rs` `ShardWriter::apply_global` | `RTDB.Multi.AlignedSwitch` (`an_aligned_replay_turns_multiplexed_at_the_first_multiplexed_frame`, `an_aligned_replay_turns_multiplexed_at_a_split`, `every_multiplexing_kind_switches`, `a_replay_folds_witnesses_only_below_its_switch`, `a_follower_folds_the_witnesses_the_writers_folded`, `a_replay_opened_multiplexed_folds_no_witness`, `at_one_shard_every_witness_folds`, and `Controls` ablations) and `shells/aligned-switch.json` |
| SHARD-v1 §6.2: a session write's joined read across shards resolves at the one linearizable read it opened; across shards its base is home's part re-cut by `part_at` at the read's version `v_r` (refused below the part's own cut or in another database), so its claim is scoped at `v_r`; materialization looks an entity up in the base and every other part holding its table and keeps the first found, which is the row's where the parts agree; the anchor is the first place named, at home when home owns it, and never chooses the claim | `session/src/connection/placed_write.rs` (`open_batch`, `batch_at`, `Across::anchor`, `finish`), `session/src/node_runtime/database.rs` (`open_batch`, `open_across`), `resolve/src/resolver/writer_batch.rs` (`SqlResolve::open_across`, `peers`, `WriterBatch::stage`), `fold-persisted/src/read.rs` (`part_at`), `cell/src/database_handle/placement.rs` (`Placement::anchor_write`) | `RTDB.Multi.JoinedRead` (`an_across_write_seals_its_claim_at_the_read_s_version`, `a_one_shard_write_resolves_at_its_read`, `part_at_refuses_a_cut_below_the_part`, `a_claim_at_the_read_s_version_passes_until_a_later_write`, `materialization_finds_a_row_on_any_part_holding_its_table`, `at_one_shard_materialization_reads_the_base`, `a_write_on_another_shard_is_anchored_there`, `the_anchor_never_chooses_the_claim`, and `Controls` ablations) and `shells/funded-clock-range.json` |
| SHARD-v1 stage 2 wake and own-log trim: a woken own-log shard replays its listed root plus its stream's frames above the root's frontier, read by version across home's log through `Stream` and its own log above, with home's global records below each frame applied before it; the wake takes each shard database over before reading it; the new home resumes above the old lease's version and time, and takes a version of the old lease as complete only once the replayed head or a frame above the lease covers it; an own log is trimmed only after the root of roots listing its root is published, through a root above `Stream`, below the own gate's replay start | `writer/src/multi/shard/sharded.rs` (`MultiDatabase::wake_own_shards`, `Sharded::{publish, trim_own}`), `writer/src/multi/shard/own_log.rs` (`tail_across`), `writer/src/multi/shard/writer/adoption.rs` (`ShardWriter::replay_stream`), `writer/src/multi/shard/home/own.rs` (`Home::resumed_own`), `writer/src/multi/shard/home.rs` (`Home::open`, `below_lost_lease`), `writer/src/multi/shard/flush.rs` (`TrimLedger::trim_point`) | `RTDB.Multi.OwnWake` (`tail_across_is_the_stream_s_frames_in_range`, `the_wake_folds_exactly_the_frames_above_the_root`, `a_global_applied_before_a_frame_lies_below_it`, `an_old_seat_appends_nothing_after_the_takeover`, `a_new_home_grants_above_the_old_lease`, `a_replayed_version_reads_complete_and_the_old_lease_s_rest_does_not`, `a_frame_above_the_old_lease_completes_it`, `an_own_log_is_trimmed_only_through_a_listed_root_below_its_replay`, and `Controls` ablations) and `shells/own-wake.json` |
| SHARD-v1 stage 2 lost own-log append: while unresolved, home takes the shard as complete through no version at or above a lost one; it is resolved only from a read of the log after a takeover (the port's recovery, the writer's reopen, or a failover with the epoch fence), from below the lowest lost version; a lost owed frame is reported landed or owed again, never both, and forwarded at most once; a copied tail past `U` is refused before anything is applied | `writer/src/multi/shard/home/own.rs` (`OwnStreams::lost_through`, `Home::{lost_own, lost_mail_own, lost_floor, resolve_lost_own, landed_own}`), `writer/src/multi/shard/home.rs` (`complete_through`, `completeness`), `writer/src/multi/shard/own_log.rs` (`OwnLogPort::{recover_held, reopen}`, `fail_over_own`, `copied_within`, `adopt_own`, `merge_own_into_home`) | `RTDB.Multi.LostOwn` (`no_version_at_or_above_a_lost_append_is_complete`, `the_read_after_the_takeover_is_final`, `the_read_from_the_lowest_lost_version_holds_every_lost_frame_that_landed`, `a_lost_owed_frame_is_landed_or_owed_again_never_both`, `a_landed_frame_is_forwarded_at_most_once`, `a_tail_past_u_is_refused_before_anything_is_applied`, and `Controls` ablations) and `shells/lost-own.json` |
| Pass C3: `LifecycleDesk` typed receipt idempotence under `ReceiptKey` and the single per-pool `expired_through` watermark | `cell/src/lifecycle/desk.rs` `LifecycleDesk::admit`, `cell/src/records.rs` `ReceiptKey::check_admission`, `ControlRecords::{begin_receipt, finish_receipt, advance_receipt_watermark}` | `RTDB.Cell.Receipts` (laws and `Controls` ablations) and `shells/lifecycle-receipts.json` |
| RESTORE-CHAIN: a verified restore chain page is linked from its bound start (verified `last_restore`, birth, or a nonzero marker) to `NextMarker`, `Birth` at a link with no predecessor, or an authenticated `Floor` strictly above the retired marker; no entry follows a birth-terminated link; the read enforces the head evidence scope | `adapter-server/src/protocol/seal_evidence.rs` `verify_restore_chain_page`, `verify_restore_chain_page_with` (`ExpectedLink`, `RestoreChainStart`), `cell/src/head_access.rs` `HeadAccess::restore_chain` | `RTDB.Serve.RestoreChain` (laws and `Controls` ablations) and `shells/restore-chain.json` |

P1's trigger uses `CustodyIndex::may_hold`, with P2 covering membership for the original listed and `Any` indexes.
P16 extends the witness binding so an output must exclude the group through a listing or a plan-backed exclusion.
A carried output is judged at the input's earlier position and stays tainted whenever its index may hold the group.

P2 lives in `RTDB.Repr.Catalog.CustodyIndex`.
Its page input is the sequence of custody groups projected from put cells by `with_page`.
Its file input is the sequence of successfully written pages, and its table input is the sequence of descriptors enumerated by `live_files`.
The model represents each group's identity by equality and each listing by its membership, independent of wire order.
The correspondence to Arrow projection, descriptor decoding, and catalog persistence is by source review.

The Lean controls are `truncate_at_limit_loses_a_group`, `dropping_a_live_file_loses_its_group`, and `reading_missing_as_empty_loses_a_possible_group`.

P3 models head identity by database, version, and segment.
Its roll chain begins at the placing head and inductively preserves that origin only for a later head of the same database.
The correspondence to the reopen guard in `DatabaseCatalog::placement_for` and its callers is by source review.
The controls compare a fresh placement at the same segment with a different version and show what happens when either roll guard is removed.

P4 proves that a nonfinal disposal waits on its own origin, a final disposal waits on every origin, and a destroy requires durable revocation evidence and the matching origin's mark.
The source checks require disposal to check before deletion and the founder to check the whole family again before removing its birth record.
They bind the deferral incident to the earliest relevant deadline and the upper bound of a fresh witness, or an absent witness.
The receipt-order proof is bound to the serial route.
The batched receipt hole remains open in P4 and the Lean model exhibits which invariant a receipt without durable debt violates.

P5 uses `Core.Values` for unsigned lexicographic byte order and the sign-flip lemma.
It models text and keyword comparisons over their UTF-8 bytes and UUIDs over sixteen bytes.
The correspondence to Rust's derived comparisons and `to_be_bytes` is by source review.
The controls reverse the expected order when the sign flip is omitted, the byte order is reversed, or text carries a length prefix.

P6 projects the log onto the positions committed under one principal-scoped retry key.
It models `erase_rows` under the serialized writer and its log fence, with the retained suffix either scanned completely or reported unknown.
A crash after `record_attempt` can leave the anchor without an append, and receipt expiry leaves the anchor and committed-position history intact.
The new-key result concerns a completed erase of its selected subjects and retains every prior mask.
The correspondence to the storage and log ports is by source review.

P18 checks the split in `301e70bdc2` by comparing the writer scan with its predecessor.
The adapter passes the same writer and gathers its store, domain, and database into `EraseSite`.
It loads the first attempt through those handles and passes its position with the same key to the writer.
The scan converts that position with the writer's coordinates, takes the floor and head from the same state, and reads and decodes `self.db_log` above the converted position through the captured head.
The bytes of the scan are identical apart from its visibility; its 65,536-record budget is unchanged.
The Lean scan's `start`, `floor`, and `head` are these log coordinates, with `.unknown` for a trimmed, over-budget, or unavailable suffix.
The shell controls target an over-budget scan that returns clear and admission that skips the recorded-frame check.

P9 models a cursor as the next unread position per partition, with a single ordered coordinate for PostgreSQL.
A consumed batch provides positions below its end; projected row ordinals distinguish writes sharing one upstream position.
The uniqueness theorem is per binding and includes any sequence of committed records and recoveries that reopen the same durable prefix.
It distinguishes committed, eligible rows from positions consumed with no write after conversion or erase filtering.
The receipt proof covers the binding and cursor input to the hash.
The source checks bind the one-record row and cursor transaction, writer serialization, both binding guards, replay filtering, and the PostgreSQL path that adopts an LSN after the port returns.
Connect seeks from the writer cursor and awaits the same port before proceeding.
Rebind and restore are covered by the stopped binding and retained replay boundary laws.
The replay equivalence is for value-bearing puts; a delete can reassert absence without restoring a value.

P10 binds the read cut, masking check, and custody scan to the same `head` parameter.
It also requires the masking check to propagate failure before constructing `AdmittedRead`.
The structural controls substitute another head and remove the check.

P12 binds the role accessors, their refusal paths, and the head passed from the Multi and native feed implementations.
The structural controls substitute another feed head, remove a writable attachment's writer role, and allow protected delivery without authority.
Flight selects `Lifecycle` before adapter erase and refuses an absent capability.
On each pass `Changes::poll_workload` marks the applied watcher before re-admitting the root and reading through the returned cut, which also supplies Flight's delivery view.
The unscoped feed reads inside the plaintext context it returns for delivery.
Additional controls bypass Lifecycle admission, move the applied mark after admission, and switch context for the read.

P14 binds the retained-frame upper bound and position check before decoding, both mirror fallback conditions, and the path from the discovered family to the confined store and its buffer pool.
It reuses the P10 controls for the same-head masking check.

P17 extends the measured P2 index with bounded, ascending exclusions.
It models the writer's filter as provenance for exclusions and uses the P16 catalog contract for validation against the plan.
The structural model decodes a missing or invalid file summary conservatively and proves each live file's possible groups are covered by the table join.
Its controls target union in place of intersection, preserving exclusions for listed or inserted groups, and altering the measured list during filtering.

P20 models the ten sub-folds as separate projections and treats ordinary steps as partial updates to one projection.
The source checks bind each effect arm and the current head arguments, and check that both entry points dispatch and enforce limits on a clone before returning it.
The witness model raises the lower bound and filters pin expiries against that new bound before validation.
The source checks also bind the witness update and the strict pin expiry comparison.
The proof concerns semantic sub-fold state; the read-mask memo is a derived cache that a clone does not inherit.
The controls expire against the prior bound, return a changed clone after the limits check fails, and call an extra sub-fold from an ordinary effect.

The held-row correspondence checks that the relocated reads keep the captured context and requested cut, with the historical purge floor checked before reading.
It binds the expiry nomination to the scope, owner, relation, identity and held coordinates, requires a live witness before sealing, and binds resolution to the same coordinates and checked lifetime.
The history cursor becomes eligible to issue evidence on successful exhaustion.
The clock and point-coordinate laws remain in the system-time Verus area.
The controls substitute local time for the held system coordinate and allow evidence after reading a nonterminal batch.

P22 models register writes through the decision and drop entry points.
Resume, busy, and replay preserve the current register, while a refusal allows the next request to write a new deciding record.
The model's 16-byte and 32-byte fields are the UUID's encoded bytes and the capture digest.
It proves the versioned 49-byte encoding round trip and distinguishes an empty memo from a sealed decision.
The disposal witness compares the successor, digest, and expected end position with the dropped register.
The system timestamp is part of the register's decision and is absent from the log memo.
The source checks bind the transition arms, observed-tag drop, byte framing, same-database register read, and the witness guards.

The held access path correspondence binds the record of an ordered range to the admitted relation context and its release cutoff.
A lifetime range reads at the held present and checks the earlier of the verified cutoffs as it visits each row in the fallback.
Release rechecks the live relation and excludes the cutoff itself before returning the page and evidence.
Historical ordered ranges take the admitted system cut for their context.
The controls admit the cutoff and take the latest row expiry instead of the earliest.

P23 proves that same-scope spans matched by adjacent endpoints tile their source interval.
The decoder requires strictly advancing spans with no endpoint below minus one, and the backward walk either reaches minus one in the head scope or rejects the candidate.
Within that interval a page generation has exactly one covering pack.
The read uses the directory entry for the generation and digest and checks the reference length, and the tree checks the bytes' length and digest before decoding.
The replay model takes the catalog's live trie inventory in source order and requires every trie above the checkpoint to be level zero.
Its selection preserves order and visits each selected trie once, using the catalog's uniqueness of trie keys and its partition of live events.
Source checks bind the inventory to the advance and read loops, and bind the complete live inventory and all recorded pack retirements to rebuild publication.
The erase fold makes the incremental guard fail on any input erase.
The adopted-block row-count area remains valid for its helper, with the structural checks covering live publication and replay.

P24 models the seat's unique optional capability, its published segment and retained tail, and the window while the roll holds the write lock.
The model projects Logkeeper's definite expiry onto an empty first append and allows an unknown append to be recovered or absent.
The only local resend follows a definite expiry and uses the original position, so it cannot duplicate a landing.
The rolled tail takes the stand at the swap, after any covered removal, and includes the recovered predecessor.
A fresh read encountering the new segment waits for publication before checking it against the stand.
Park and handoff read the head version naming the seat's segment, and a head fork that rolls uses the new base minus one in the parent's application positions.
The dependency source checks bind Logkeeper from `Writer::reseal` to the same-version CAS and the successful create-only key write before it.
The bound files are identical between the original proof pin `c6d2447fa928010262fa0293fb41d41b6c2e4d0d` and the SCALE-v1.1 pin `9646818f07878dd3661e6adc3778ae069a04d858`.
The key record carries the expected head version and lives under the database prefix.
Point `LOGKEEPER_SOURCE` at that checkout for the deferred dependency checks and the control that moves the CAS before key preparation.
Clause 8's local gate reads the fence flag while holding the capability exclusively, after append and checkpoint calls have returned.
A lost CAS marks the old stand and the lifecycle withdraws or drops the writer, with no second in-place attempt.
The pinned Logkeeper path records the unused genesis as an orphan, and each quorum certificate authenticates its own recovered end.
The quorum intersection model bounds every acknowledged position by the winner's recovered end, and the original resend law excludes a local retry of `Unknown`.
Each eligible attempt can install on the starting register, and after the first wins the other cannot install at the old version.
The recovery proof accepts distinct certificates for the shared predecessor and covers the acknowledged prefix for either winning order, even when the unacknowledged tails differ.
The pinned keeper, recovery and publication checks bind the signed accepted position, certificate and expected register tag.

P15's predicate theorem projects the physical scans to authenticated entity identities and keyed IIDs.
The retained-root coverage law uses the inventory of readable fork roots and the capture ordering that puts writes after a complete resolution above the erase time.
The source checks bind root resolution to the newest and registered roots, including pinned roots, and read resolution to the captured head.
They bind the all-scope proof to coverage through each rooted member's newest root, the durable resolution record, and the key-home revoke after the gate.
The same checks preserve the scope-only effect, the deterministic retry key and incident paths for disposal and spent predicates.
The in-flight proof takes a minimum of the own-fold deadlines and each missed IID's recorded interval, so retaining only the latest mask cannot discard an earlier recorded deadline.
The comparison admits equality on the keeper lower bound, and without a fresh witness a missed erase prevents delivery.
The closed-erase proof uses the minimum timestamp sentinel with the maximum configured offset, which is below the keeper's civil time.

P19 checks the monotone format floor on the live transition through the `fold_format_floor` Verus area.
The retired classic `fold` harness remains retired.
The source correspondence checks the remaining sub-fold rules against their current modules.
Forks take their head and lineage origin from the pinned root and their read visibility from the selected cap under that root.
The child starts database-local holds, fences, erases and restore history fresh while inheriting the lineage, floors, history window, used placement ids and the source binding under its original owner.
A restore clips definitions and custody placements, holds the existing fences and erasure state, adds a cap, and rewinds the source binding without rewinding its cursor.

The P4 receipt-routing checks bind both request branches, every batch ingress and the transition through the serial writer to the reply.
The serial gate selects every revoked group named by the request that the committed head records as owned by this database.
This selection also applies to a stored receipt for an older revocation.
A failure to owe any selected destroy prevents the response, independently of the attempt to execute it.

P25 restores `fold`, `reclaim_kernel` and `replica_admission` with surviving mounts.
The retained Kafka fence and barrier tests stay on Kafka's kernel, while Multi writer authority is checked against the exact won Logkeeper head and its recovered prefix.
The classic prepared-and-announced recorder and replica sequence read-back have no current matching record types.
The replacement Multi proof checks the selected root's authenticated page and fold digests, the replay overlap position and digest or decoded epoch and record, application before receipt, and settlement before a root cut.
The classic three separate areas and their Lean links are retired.

P15 disposal paging uses the upper bound of a keeper interval, which may be reused and widened.
Widening the upper bound can only page earlier.
In-flight delivery still checks the lower bound of a fresh challenge.

P26 reads the ordinary Store resolver at its current path and projects the selected put and delete batches into their original effect order.
Bounds on the same key use the staged value rather than the held value once a bound has updated it.
The ordinary stamp uses the raw writer sample and log position while the effects use the receipt's SQL time.
The replay checks follow the accepted effect vector through decoding, staged application and the exact database cut.
The Store view filters versions at that cut under the binary key, returning the winning put when present and an empty result when a tombstone wins.
The BranchIndex and mixed original receipt scripts load the historical RTDB sources cited for those proofs, and the supplier and publication lemmas used as composition premises also read their original source revisions.

P30 binds the create-only drop deadline before the terminal seal and the lifecycle reply and erasure proof to that record.
The disposal proof covers all unfinished outcomes once the recorded deadline is read, the widened upper bound, the missing-witness case, and the unchanged result returned by the pass.
A failed deadline read pages for any unfinished result and leaves that result intact.

P31 retires `direct_archive_plan`, `owned_change_group`, `owned_flight_decision`, `prepared_landing_basis` and `retained_control_position` with their callers.
Their last registrations and the held-path and held-row shell excerpts are available at `6b28d62a2d^`.
The funded transaction binds its business time to the admitted clock slot and its terminal receipt to the original seat.
Placed SQL writes validate their sealed original read footprint, checking point erases, half-open ranges, whole tables for compound keys and valid-time crossings.

P21 projects the selected page, its terminal successor, the same-length overlay and the keyring compare-and-swap into the page model.
The audit binding distinguishes outside reach from subtree views, and follows both metadata replacements and the artefacts each patch dropped.
The derived coverage model connects the final ledger check, writer-stamped mark and stale-artefact audit after a concurrent erase.
The incident checks cover the owed set the pass returns. Whether that set contains every outstanding erase after an early error remains open.

P27 binds the checked `LostEnd` and the successor's own live registration before any release edit.
The final retirement waits for the lost database's current roots and protects objects other lineage members still reach, using the same refreshed root inventory for orphan collection.
The release waits for destroys from the lost database, retries deregistration after the release marker and enters disposal once its last child and open edge leave.
Ordinary collection waits for the marker after observing either the lost head or its final retirement record.
A checked drop authorizes the release of the predecessor that names that successor, and the last child's disposal retries a pending predecessor sweep.

P29 binds reply admission to the requested seal kind and the exact or covering cut, and a roll to the predecessor's verified final seal or empty genesis.
The signed path checks the predecessor end and chain, and reseals preserve their signed span.
Both terminal order paths settle the original cut using genesis at zero or kept evidence at a positive cut.
A fence-only terminal decision validates the parked register's checkpoint against the settled head before keeping it and requires the parked epoch to precede the terminal head version.
The pinned Logkeeper contract requires a quorum of distinct, trusted member signatures for the certified end and chain.
On an empty continuation, every counted reply agrees on that end and chain.
A positive cut with neither verified arm leaves the order pending and returns retryable `rtdb/terminal-unsealed`.
Offline terminal verification checks the certified cut against the receipt's database, parked epoch and chain.
Parked heads also bind the observation's scope, basis and root, with the observed epoch at or below the head version.
The batch verifier accepts only the Exact arm.
The terminal register preserves the kept evidence when it records Dropped.
Public replay looks up the terminal decision by database id and authorizes and routes to its recorded pool and name.
The drop preserves this scope, even when the name is rebound.
A matching replay reads the same kept evidence, and a new order must resolve a live serving name.

P29 binds Exact submit replay to the original batch position recorded by the folded receipt.
The keeper's original signed span or the immutable segment pack supplies the evidence at that position.
Awake and parked reclamation use the returned head after the annex raise or a read of the already committed floor.
The collector takes the database from that log and the cutoff from that head's annex.
An unfinished or failed raise supplies no new cutoff for deletion, and a crash after a successful raise can leave excess history for a later pass.
A pack can retire strictly below the committed floor, and the pack at the inclusive floor stays until disposal or a later advance.
Root retirement uses both annex coordinates and protects the newest published basis at or below the effective boundary.
Heads projects and verifies the floor from the same observation as the recorded cut.
An annex-only CAS advances the version and preserves the writer epoch, cut, last seal and feed tail.
A versioned seal inherits the annex from the head it replaces.

P29 also binds successful Heads replies to the effective floor at the observed head.
A positive committed annex uses the original Exact batch, and an empty annex uses the database's genesis or authenticated inherited cut.
The floor admits its own cut and higher positions, while restore independently checks whether the requested position still survives.
Parking leaves the annex at the inherited floor while the proposed position is in the inherited prefix.
The child's Exact singleton birth opening authenticates the fork coordinates, and a declared-loss floor binds the surviving prefix to the predecessor's checked lost End.
Rewind keeps the birth selection and the accumulated erasure state when it masks the child's later writes.
FORMAT 141 encodes separate inherited proof arms in the Restored record.
The writer verifies the Exact marker and reads back the matching saved proof before exposing the new head, and a retry returns that receipt.
FORMAT 143 installs the checked inherited evidence and source annex together in the destination's create-only head write.
Heads and Rewind use the destination observation, with the committed annex taking precedence over the inherited evidence.
A declared-loss successor records its checked predecessor basis before its name binds.

H3/H5 binds the writer's salt-prefixed payload to separate digest and leaf domains and commits the encoded header with that leaf.
The writer adapter constructs and seals one new payload per prepared frame.
The checked reader verifies the public opening under the signed batch at its original segment and position, recomputes from the authenticated payload, and releases only plaintext consistent with the header.
A public opening or recomputation mismatch takes the writer-fault path.
The record open reads the key home afresh, and object puncture removes the one-page record key from the derivation cover.
The punctured view exposes neither payload nor salt through the reader.
The Arrow patch re-encodes event rows under the event schema and computes a page digest from the replacement bytes.
It takes no frame salt or frame commitment as input.
Keeper trim moves each original commitment from the live record into the genesis-indexed trimmed prefix.
Segment drop replaces the live slot, including that prefix, with its tombstone.
The Lean model composes these checks with abstract hash, signature and authenticated-decryption operations.
The public filtered-birth header carries child and parent database IDs, the parent cut and the optional 32-byte filter digest.
The digest hashes the canonical selection with the birth record's salt in its own domain, and the same salt feeds the record leaf.
The retained seal pack, Forked receipt and FORKED feed event reuse that public header opening.
The filter exchange resolves the child's immutable feed interval or current read authority, then checks the authorization and pool again before delivery.
The exchange reads the original signed position, checks the stored opening and commitment, and decrypts and recomputes before it returns the selection and salt.
Custody verification checks the singleton birth seal and recomputes the digest from the canonical filter and 32-byte salt.
The staged selection and committed birth payload use the same record leaf key and record salt.
Puncturing that key closes both openings while leaving the public signed digest available.
The hiding property uses the cryptographic abstraction for the salted hashes and ciphertext.

P22 binds the fork witness to both lineage manifests and the exact coordinates written before the birth root.
The successor check reads the same domain store regardless of the successor's pool or writer placement.
A local awake head is parked and reread before routing.
`Begin::Decide` requires a parked observation at the expected position, equality of both time options and a matching successor check.
Logkeeper compares `expected_end` with the cold through position or the recovered hot segment end before installing the terminal head through the versioned compare-and-swap.
An ended head in the local pool uses recovery, which returns `Gone` before `Begin::Decide` when the register is absent.
Recovery can resume a matching pending decision, settle a competing pending decision against the head, or return the standing decision from Sealed or Dropped.
The time equality law uses the option that storage returns.
Park and cold restore resolve the time through the same fold lookup as terminal admission.
At a scoped restore marker that lookup uses the reported time option, including absence, even when the fold uses a concrete cap to mask files.
An unscoped marker maps `Timestamp::MIN` to absence, and other cuts use the batch predecessor.
The head register binds the parked observation to the version and cut and carries the full time option through restore exposure to Heads.
A moved End retains the source cut evidence when it ends at the same positive position.
Pool adoption resolves the moved position through the same terminal cut-time lookup and pairs it with the source frame digest.
The destination installs that pair with the newly created cold head only when the adoption's database and position match.

The split check reads each completed fork reservation, both lineage manifests and the signed singleton birth.
It compares the birth position, recorded time and filter digest with the order.
The terminal register, split head, receipt and pool feed carry the same ordered child IDs and 32-byte digests.
The split disposal witness requires the exact end and ordered digest pairs from the dropped decision.
For a positive split cut, settlement and receipt replay use the parent's Exact writer evidence or the verified FenceBacked checkpoint.
The same kept receipt is replayed from both the sealed and dropped register states.


A scoped read batch or changes page linearizes at its final scope check after capture.
The lease begins at the acknowledged send, and the proof uses the common keeper of the acknowledgement and fence quorums.
Ceiling drift and one millisecond of keeper timer precision make the lease expire before a successor's quiet fence.
Voluntary fencing invalidates local lease admission, and a roll needs a new segment acknowledgement even when it keeps the epoch.
A current suspension read gates the final check, and failure of the local lease selects a remote head read.
Both phases of a declared loss wait for the same deadline before taking the database turn.
Encoding and handoff may follow the fence, with the read's custody grant still checked at handoff.
Scoped Heads uses its remote observation with the suspension check before reply.
The pre-selection epoch check described by Allium remains open.


A suspension scan starts at the greater of its requested position and the fence.
A gap before a recorded breach leaves the release cut in place and chooses the verified cut for the retry.
An empty scan or a failed register write cannot advance release.
An accepted clean scan extends the verified prefix only across overlapping, read positions.
Once the register records a breach, later segments can be released after reading while the verified prefix stays frozen.


Collection and outside-erasure discovery walk a birth edge only when the catalog reaches the candidate or an erasure predecessor.
An unflushed declared-loss successor retains the filtered projection and registers its reverse reference under that catalog's owner.
A child with a remaining child or open edge keeps its birth record and reverse reference.
The archive encoder retains the first singleton birth opening and original seal before segment reclamation.
History retirement and disposal apply the same pack rule to the birth batch.
The scoped head retains the signed birth opening independently of the archive.
