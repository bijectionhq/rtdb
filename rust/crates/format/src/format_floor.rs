use rtdb_value::error::{Anomaly, Result};

/// The writer format this build writes, and the highest one it reads.
/// Encoding cutovers raise it. The cutover table in `dev/doc/bounded-writer-cutover.md` records each version.
pub const FORMAT_VERSION: u32 = 281;

/// The lowest format this build reads: with no backward compatibility, the one it writes.
const MIN_READ_FORMAT_VERSION: u32 = FORMAT_VERSION;

/// The format of every log written before format floors existed, which a log without a floor is read at.
const FIRST_FORMAT_VERSION: u32 = 102;

pub const FORMAT_UNSUPPORTED: &str = "rtdb.fold/format-unsupported";

pub const FORMAT_BELOW_FLOOR: &str = "rtdb.fold/format-below-floor";

/// Whether this build writes above `floor`, the floor a log has raised so far, and so has to raise it first.
pub fn raises_format_floor(floor: u32) -> bool { FORMAT_VERSION > floor.max(FIRST_FORMAT_VERSION) }

/// Refuses a log or root whose format floor is above what this build reads, so the caller can redirect it to a newer
/// node, and one whose floor is below what any build reads, which no node can serve.
pub fn require_format(floor: u32) -> Result<()> {
    let format = floor.max(FIRST_FORMAT_VERSION);
    if format < MIN_READ_FORMAT_VERSION {
        return Err(Anomaly::unsupported(FORMAT_BELOW_FLOOR,
            format!("The log was written at format {format}, below this node's lowest readable {MIN_READ_FORMAT_VERSION}"))
            .with_context("format-floor", floor.into())
            .with_context("lowest-readable-format", MIN_READ_FORMAT_VERSION.into()));
    }
    if format <= FORMAT_VERSION { return Ok(()); }
    Err(Anomaly::unsupported(FORMAT_UNSUPPORTED, format!("The log needs writer format {floor}, above this node's {FORMAT_VERSION}"))
        .with_context("format-floor", floor.into())
        .with_context("supported-format", FORMAT_VERSION.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_280_predates_search_cow_tree_format_17_and_search_manifest_removal() {
        assert_eq!(require_format(280).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_279_predates_claim_evidence_branch_removal() {
        assert_eq!(require_format(279).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_278_predates_placed_reclaim_removal() {
        assert_eq!(require_format(278).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_277_predates_shard_runtime_removal() {
        assert_eq!(require_format(277).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_276_predates_scan_access_claim_and_top_k_route_removal() {
        assert_eq!(require_format(276).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_275_predates_head_feed_removal_and_v13_scoped_heads() {
        assert_eq!(require_format(275).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_274_predates_predicate_keys_and_custody_vault_removal() {
        assert_eq!(require_format(274).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_273_predates_funding_decision_clock_and_managed_workload_removal() {
        assert_eq!(require_format(273).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_272_predates_reclaim_ledger_and_garbage_as_of_removal() {
        assert_eq!(require_format(272).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_271_predates_unit_declared_loss_restore_proof_and_v12_scoped_heads() {
        assert_eq!(require_format(271).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_270_predates_unified_collection_family() {
        assert_eq!(require_format(270).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_269_predates_legacy_retry_and_resolve_removal() {
        assert_eq!(require_format(269).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_268_predates_x13_series_retirement_and_rtdb_keys() {
        assert_eq!(require_format(268).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_267_predates_cose_trust_root_set() {
        assert_eq!(require_format(267).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_266_predates_receipt_not_after_horizon() {
        assert_eq!(require_format(266).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_265_predates_schema_page_index_declarations() {
        assert_eq!(require_format(265).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_264_predates_canonical_rtdb_ipc_encoder() {
        assert_eq!(require_format(264).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_263_predates_placed_disposal_coverage() {
        assert_eq!(require_format(263).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_262_predates_derived_record_owner_view_and_build_keys() {
        assert_eq!(require_format(262).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_261_predates_canonical_arrow_extension_names() {
        assert_eq!(require_format(261).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_260_predates_upload_intent_and_record_reclaim_sealing() {
        assert_eq!(require_format(260).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_259_predates_native_blob_store_provider_leaves() {
        assert_eq!(require_format(259).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_258_predates_row_prefix_feed_removal() {
        assert_eq!(require_format(258).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_257_predates_allocated_only_cow_pages() {
        assert_eq!(require_format(257).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_256_predates_pass_f_source_state_cutover() {
        assert_eq!(require_format(256).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_255_predates_route_control_record_and_tier_removal() {
        assert_eq!(require_format(255).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_254_predates_fork_genesis_sections() {
        assert_eq!(require_format(254).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_253_predates_s3_proto_removal() {
        assert_eq!(require_format(253).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_252_predates_custody_write_path_and_reclamation_exit() {
        assert_eq!(require_format(252).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_251_predates_name_and_census_fence_control_records() {
        assert_eq!(require_format(251).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_250_predates_transit_type_removal() {
        assert_eq!(require_format(250).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_249_predates_beacons_without_body() {
        assert_eq!(require_format(249).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_248_predates_sealed_erase_progress_family() {
        assert_eq!(require_format(248).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_247_predates_blob_error_and_key_unification() {
        assert_eq!(require_format(247).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_246_predates_typed_anomaly_kind_and_diagnostics() {
        assert_eq!(require_format(246).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_245_predates_search_delta_removal() {
        assert_eq!(require_format(245).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_244_predates_store_v1_engine_exit() {
        assert_eq!(require_format(244).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_243_predates_metadata_patch_without_dropped_list() {
        assert_eq!(require_format(243).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_242_predates_control_member_register_cutover() {
        assert_eq!(require_format(242).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_241_predates_backend_catalog_ledger_removal() {
        assert_eq!(require_format(241).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_240_predates_birth_history_label_removal() {
        assert_eq!(require_format(240).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_239_predates_created_genesis_without_body() {
        assert_eq!(require_format(239).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_238_predates_commissioning_removal() {
        assert_eq!(require_format(238).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_237_predates_canonical_signed_birth() {
        assert_eq!(require_format(237).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_236_predates_source_watch_projection_cutover() {
        assert_eq!(require_format(236).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_235_predates_unpinned_reader_lease_floor() {
        assert_eq!(require_format(235).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_234_predates_secret_vault_prefix() {
        assert_eq!(require_format(234).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_233_predates_database_deadline_removal() {
        assert_eq!(require_format(233).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_232_predates_source_step_admission() {
        assert_eq!(require_format(232).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_231_predates_optional_entry_time() {
        assert_eq!(require_format(231).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_230_predates_sealed_header_variants() {
        assert_eq!(require_format(230).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_228_predates_submit_frame_v5_and_split_adapter_protos() {
        assert_eq!(require_format(228).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_227_predates_head_annex_v4_control_section() {
        assert_eq!(require_format(227).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_226_predates_unified_tagged_wkb_spatial_encoding() {
        assert_eq!(require_format(226).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_225_predates_restored_record_openings_and_restore_chain() {
        assert_eq!(require_format(225).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_224_predates_the_canonical_cut() {
        assert_eq!(require_format(224).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_223_predates_folded_row_deadlines_and_restore_reconciliation() {
        assert_eq!(require_format(223).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_222_predates_undone_read_refusal_and_restore_chain() {
        assert_eq!(require_format(222).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_221_predates_microsecond_deadlines() {
        assert_eq!(require_format(221).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_220_predates_adapter_census_moments_and_as_of_micros() {
        assert_eq!(require_format(220).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_219_predates_independent_fork_birth_timestamps() {
        assert_eq!(require_format(219).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_218_predates_durable_census_read_fence() {
        assert_eq!(require_format(218).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_217_predates_keeper_witnessed_batch_commit_times() {
        assert_eq!(require_format(217).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_216_predates_census_moments_and_counters() {
        assert_eq!(require_format(216).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_215_predates_custody_group_census_snapshots() {
        assert_eq!(require_format(215).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_214_predates_lineage_mask_advance() {
        assert_eq!(require_format(214).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_213_predates_native_secondary_index_census() {
        assert_eq!(require_format(213).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_212_predates_persisted_census_rebuilds() {
        assert_eq!(require_format(212).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_211_predates_erase_expected_head_cas() {
        assert_eq!(require_format(211).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_210_predates_resume_expected_head_cas() {
        assert_eq!(require_format(210).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_209_predates_exact_shared_fork_census() {
        assert_eq!(require_format(209).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_208_predates_census_erase_ordinals() {
        assert_eq!(require_format(208).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_207_predates_read_page_register_identity() {
        assert_eq!(require_format(207).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_206_predates_capped_shared_fork_census() {
        assert_eq!(require_format(206).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_205_predates_paged_census_continuations() {
        assert_eq!(require_format(205).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_204_predates_batched_group_census_replies() {
        assert_eq!(require_format(204).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_203_predates_ordered_census_register_edits() {
        assert_eq!(require_format(203).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_202_predates_the_writer_census_fold() {
        assert_eq!(require_format(202).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_201_predates_filtered_birth_census_totals() {
        assert_eq!(require_format(201).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_200_predates_fork_filter_unions() {
        assert_eq!(require_format(200).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_199_predates_the_birth_census_register() {
        assert_eq!(require_format(199).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_198_predates_census_replacement_evidence() {
        assert_eq!(require_format(198).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_197_predates_the_logical_census_fence() {
        assert_eq!(require_format(197).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_196_predates_footprint_grant_roots() {
        assert_eq!(require_format(196).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_195_predates_created_birth_evidence() {
        assert_eq!(require_format(195).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_194_predates_keeper_replay_range_continuations() {
        assert_eq!(require_format(194).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_193_predates_keeper_replay_vectors() {
        assert_eq!(require_format(193).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_192_predates_logkeeper_range_births() {
        assert_eq!(require_format(192).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_190_predates_signed_frame_offsets() {
        assert_eq!(require_format(190).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_189_predates_pending_row_due_delivery() {
        assert_eq!(require_format(189).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_188_predates_row_deadline_submit_receipts() {
        assert_eq!(require_format(188).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_187_predates_row_deadline_timers() {
        assert_eq!(require_format(187).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_186_predates_sealed_changes() {
        assert_eq!(require_format(186).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_185_predates_terminal_row_deadline_retirement() {
        assert_eq!(require_format(185).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_184_predates_filtered_sharded_feed_brokers() {
        assert_eq!(require_format(184).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_183_predates_row_due_feed_notices() {
        assert_eq!(require_format(183).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_182_predates_frame_addressed_record_units() {
        assert_eq!(require_format(182).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_181_predates_row_deadline_append_reservations() {
        assert_eq!(require_format(181).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_180_predates_frame_coordinates() {
        assert_eq!(require_format(180).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_179_predates_the_row_deadline_index() {
        assert_eq!(require_format(179).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_178_predates_row_deadline_roots_in_the_head_annex() {
        assert_eq!(require_format(178).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_177_predates_lossless_pool_head_replay() {
        assert_eq!(require_format(177).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_176_predates_row_prefix_pool_watch() {
        assert_eq!(require_format(176).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_174_predates_pool_head_replay() {
        assert_eq!(require_format(174).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_173_predates_watch_session_bytes_overload_dimension() {
        assert_eq!(require_format(173).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_172_predates_explicit_split_sources() {
        assert_eq!(require_format(172).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_171_predates_history_pin_renewals_and_adapter_unhold() {
        assert_eq!(require_format(171).unwrap_err().code, FORMAT_BELOW_FLOOR);
        require_format(FORMAT_VERSION).unwrap();
    }

    #[test]
    fn terminal_retention_cutover_refuses_the_previous_format() {
        assert_eq!(require_format(FORMAT_VERSION - 1).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_170_predates_saturating_add_receipts() {
        assert_eq!(require_format(170).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_169_predates_sharded_register_disposal() {
        assert_eq!(require_format(169).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_168_predates_peer_timer_notices() {
        assert_eq!(require_format(168).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_167_predates_root_feed_summaries_and_key_notices() {
        assert_eq!(require_format(167).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_166_predates_shard_routed_head_feed_repair() {
        assert_eq!(require_format(166).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_165_predates_pool_feed_registrations() {
        assert_eq!(require_format(165).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_164_predates_disposal_name_generations() {
        assert_eq!(require_format(164).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_163_predates_folded_placed_reclaim_history() {
        assert_eq!(require_format(163).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_162_predates_database_indexed_source_waits() {
        assert_eq!(require_format(162).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_161_predates_placed_reclaim_certification() {
        assert_eq!(require_format(161).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_160_predates_database_indexed_deadline_receipt_timers() {
        assert_eq!(require_format(160).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_159_predates_incremental_evidence_packs() {
        assert_eq!(require_format(159).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_158_predates_counted_lineage_membership() {
        assert_eq!(require_format(158).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_157_predates_the_fork_retry_watermark() {
        assert_eq!(require_format(157).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_156_predates_versioned_source_watch() {
        assert_eq!(require_format(156).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_155_predates_the_evidence_pack_manifest() {
        assert_eq!(require_format(155).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_154_predates_fenced_timer_shard_merges() {
        assert_eq!(require_format(154).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_153_predates_durable_keeper_advance_shards() {
        assert_eq!(require_format(153).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_152_predates_shared_retry_expiry_shards() {
        assert_eq!(require_format(152).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_151_predates_the_keeper_fence_state_cutover() {
        assert_eq!(require_format(151).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_150_predates_head_feed_folds() {
        assert_eq!(require_format(150).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_149_predates_certified_reclaim_history() {
        assert_eq!(require_format(149).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_148_predates_expiring_deadline_receipts() {
        assert_eq!(require_format(148).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_146_predates_head_feed_watermarks() {
        assert_eq!(require_format(146).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_147_predates_summarized_timer_shards() {
        assert_eq!(require_format(147).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_145_predates_repairable_head_publications() {
        assert_eq!(require_format(145).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_143_predates_reusable_named_deadlines() {
        assert_eq!(require_format(143).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_142_predates_self_contained_moved_head_evidence() {
        assert_eq!(require_format(142).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_141_predates_digest_only_splits_and_sealed_birth_roots() {
        assert_eq!(require_format(141).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_140_predates_inherited_restore_evidence() {
        assert_eq!(require_format(140).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_139_predates_salted_fork_filter_commitments() {
        assert_eq!(require_format(139).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_137_predates_signed_plaintext_frame_openings() {
        assert_eq!(require_format(137).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_136_precedes_durable_reverse_birth_references() {
        assert_eq!(require_format(136).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_134_precedes_archived_fork_birth_batches() {
        assert_eq!(require_format(134).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_125_predates_split_head_and_terminal_decision_records() {
        assert_eq!(require_format(125).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn per_cut_evidence_precedes_the_segment_pack_format() {
        assert_eq!(require_format(116).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn refuses_the_latest_writer_format_with_durable_store_holds() {
        assert_eq!(require_format(118).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn roots_with_fold_only_restore_markers_are_below_the_floor() {
        assert_eq!(require_format(113).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn a_floor_above_the_supported_format_is_refused_as_unsupported() {
        require_format(FORMAT_VERSION).unwrap();
        let refused = require_format(FORMAT_VERSION + 1).unwrap_err();
        assert_eq!(refused.code, FORMAT_UNSUPPORTED);
        assert_eq!(refused.category, rtdb_value::error::AnomalyCategory::Unsupported);
    }

    #[test]
    fn a_store_of_an_earlier_format_is_refused_below_the_floor() {
        for floor in 1..FORMAT_VERSION {
            let refused = require_format(floor).unwrap_err();
            assert_eq!(refused.code, FORMAT_BELOW_FLOOR, "format {floor}");
            assert_eq!(refused.category, rtdb_value::error::AnomalyCategory::Unsupported);
        }
    }

    #[test]
    fn a_format_89_store_whose_tombstones_predate_their_disposal_records_is_refused() {
        assert_eq!(require_format(89).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn a_format_99_store_with_unversioned_disposal_tombstones_is_refused() {
        assert_eq!(require_format(99).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_100_predates_serving_scope_in_lifecycle_receipts() {
        assert_eq!(require_format(100).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_101_predates_the_restore_scope_in_folded_roots() {
        assert_eq!(require_format(101).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_102_predates_labelled_drop_receipts() {
        assert_eq!(require_format(102).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_103_predates_writer_epochs_in_head_registers() {
        assert_eq!(require_format(103).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_104_predates_scope_references_in_lifecycle_receipts() {
        assert_eq!(require_format(104).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_105_predates_the_exact_cut_archive() {
        assert_eq!(require_format(105).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_106_predates_exact_evidence_in_restore_receipts() {
        assert_eq!(require_format(106).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_107_predates_reserved_database_provisioning() {
        assert_eq!(require_format(107).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_108_predates_filtered_fork_births() {
        assert_eq!(require_format(108).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_109_predates_scoped_drop_records() {
        assert_eq!(require_format(109).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_110_predates_exact_restore_requests() {
        assert_eq!(require_format(110).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_111_predates_recorded_cut_metadata_in_heads() {
        assert_eq!(require_format(111).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn format_112_predates_typed_parked_and_terminal_evidence() {
        assert_eq!(require_format(112).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn a_store_without_a_floor_is_refused_below_the_floor() {
        assert_eq!(require_format(0).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn a_log_without_a_floor_has_to_raise_it_before_writing() {
        assert!(raises_format_floor(0));
        assert!(raises_format_floor(1));
        assert!(raises_format_floor(FORMAT_VERSION - 1));
        assert!(!raises_format_floor(FORMAT_VERSION));
    }
}
