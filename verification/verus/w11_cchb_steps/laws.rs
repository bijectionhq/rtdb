//! Cross-step invariants over the pure state-machine decision modules carved from
//! `rtdb-budget` (`memory`), `rtdb-host` (`config`), `rtdb-cell`
//! (`residency`, `lifecycle/seats`, `lifecycle/acts/terminal`, `lifecycle/seats/fork`),
//! and `rtdb-cell-records` (`standing`, `fences`).

use crate::config_step;
use crate::fences_step;
use crate::fork_step;
use crate::memory_step;
use crate::residency_step;
use crate::seats_step;
use crate::standing_step;
use crate::terminal_step;
use vstd::prelude::*;

verus! {

/// Memory-budget limits never exceed their parent, overdrafts isolate their own
/// refusal causes and stop upward availability walks, and reservation absorption
/// requires matching budgets with no dependent backing.
fn memory_step_invariants_hold(
    parent_limit: usize,
    requested: usize,
    prior: usize,
    limit: usize,
    used: usize,
    share_avail: usize,
) {
    let cl = memory_step::child_limit(parent_limit, requested);
    assert(cl <= parent_limit && cl <= requested);
    let root_p = memory_step::up_has_parent(memory_step::UpKind::Root);
    let under_p = memory_step::up_has_parent(memory_step::UpKind::Under);
    let beyond_flag = memory_step::up_is_beyond(memory_step::UpKind::Beyond);
    let prepaid_flag = memory_step::up_is_prepaid(memory_step::UpKind::Prepaid);
    let bad_snap = memory_step::snapshot_step_valid(false, limit, limit);
    let prepaid_snap = memory_step::snapshot_root_eligible(true);
    assert(!root_p && under_p && beyond_flag && prepaid_flag && !bad_snap && !prepaid_snap);
    let page_cause = memory_step::cause_for_level(memory_step::UpKind::Beyond, true);
    let erase_cause = memory_step::cause_for_level(memory_step::UpKind::Beyond, false);
    let deep_cause = memory_step::cause_for_level(memory_step::UpKind::TooDeep, false);
    let lent_cause = memory_step::cause_for_denied(memory_step::DeniedKind::Lent, memory_step::CauseKind::Full);
    let large_cause = memory_step::cause_for_denied(memory_step::DeniedKind::TooLarge, memory_step::CauseKind::EraseTooLong);
    assert(page_cause is PageTooLarge && erase_cause is EraseTooLong && deep_cause is TooManyLevels);
    assert(lent_cause is ReserveLent && large_cause is Full);
    let avail = memory_step::available_at_level(prior, limit, used);
    assert(avail <= prior && (limit < used ==> avail == 0usize));
    let tight = memory_step::available_with_share(avail, share_avail);
    assert(tight <= avail && tight <= share_avail);
    let walk_unsettled = memory_step::available_walk_next(memory_step::UpKind::Prepaid, false);
    let walk_settled = memory_step::available_walk_next(memory_step::UpKind::Prepaid, true);
    let walk_beyond = memory_step::available_walk_next(memory_step::UpKind::Beyond, true);
    assert(walk_unsettled is Stop && walk_settled is Parent && walk_beyond is Stop);
    let eq_peak = memory_step::peak_should_update(5usize, 5usize);
    let hi_peak = memory_step::peak_should_update(6usize, 5usize);
    let diff_abs = memory_step::absorb_precheck(false, true);
    let backed_abs = memory_step::absorb_precheck(true, false);
    let ok_abs = memory_step::absorb_precheck(true, true);
    let pg_no = memory_step::pages_of_erase_action(true, true);
    let pg_reuse = memory_step::pages_of_erase_action(false, true);
    let pg_new = memory_step::pages_of_erase_action(false, false);
    assert(!eq_peak && hi_peak && diff_abs is DifferentBudget && backed_abs is HasBacking && ok_abs is Admitted);
    assert(pg_no is NotEligible && pg_reuse is ReuseExisting && pg_new is CreateNew);
    if let Some(total) = memory_step::combined_backing_bytes(16usize, 4usize, 8usize) {
        assert(total == 48usize);
    }
}

/// Residency capacities stay at least one, slot occupancy counters adjust by exact
/// unit deltas across swaps and wake permits, and idle/standing filters exclude
/// erase-only, parking, and reseal-pending seats.
fn residency_step_invariants_hold(limit: usize, current_occupied: usize, requests: usize) {
    let cl_zero = residency_step::clamp_capacity_limit(0usize);
    let cl_lim = residency_step::clamp_capacity_limit(limit);
    assert(cl_zero == 1usize && cl_lim >= 1usize);
    let empty_slot = residency_step::entry_occupies_slot(0usize, true);
    let wake_slot = residency_step::entry_occupies_slot(1usize, true);
    let held_slot = residency_step::entry_occupies_slot(0usize, false);
    let reclaim_ok = residency_step::tenancy_drop_reclaims_entry(true, false, 1usize);
    let reclaim_inc = residency_step::tenancy_drop_reclaims_entry(true, true, 1usize);
    let reclaim_shared = residency_step::tenancy_drop_reclaims_entry(true, false, 2usize);
    assert(!empty_slot && wake_slot && held_slot && reclaim_ok && !reclaim_inc && !reclaim_shared);
    if current_occupied >= 1usize && current_occupied < usize::MAX {
        let up = residency_step::occupied_after_swap(false, true, current_occupied);
        let down = residency_step::occupied_after_swap(true, false, current_occupied);
        let admit = residency_step::occupied_after_wake_admit(false, current_occupied);
        let drop_occ = residency_step::occupied_after_wake_drop(false, current_occupied);
        assert(up == current_occupied + 1usize && down == current_occupied - 1usize);
        assert(admit == current_occupied + 1usize && drop_occ == current_occupied - 1usize);
    }
    let vic_reseal = residency_step::idle_victim_eligible(true, true, true, true, false);
    let vic_handoff = residency_step::idle_victim_eligible(true, true, true, false, true);
    let vic_ok = residency_step::idle_victim_eligible(true, true, true, false, false);
    let dl_erase = residency_step::idle_deadline_eligible(true, true, true, true);
    let pull_none = residency_step::deadline_pulls_forward(false, false);
    let pull_later = residency_step::deadline_pulls_forward(true, false);
    let read_park = residency_step::reads_standing_now(true, false, true, true);
    let read_rel = residency_step::reads_standing_now(true, false, false, true);
    let unserved = residency_step::entry_is_unserved_seat(true, false);
    let served = residency_step::entry_is_unserved_seat(true, true);
    let kd_erase = residency_step::key_doubt_eligible(true, true, true);
    let unread_unatt = residency_step::unread_standing_stale(true, false, true);
    let req_park = residency_step::usage_request_count(false, requests);
    let req_serv = residency_step::usage_request_count(true, requests);
    assert(!vic_reseal && !vic_handoff && vic_ok && !dl_erase && pull_none && !pull_later);
    assert(!read_park && read_rel && unserved && !served && !kd_erase && !unread_unatt);
    assert(req_park == 0usize && req_serv == requests);
}

/// Seat selection restricts suspended standings to erasure seats, floors ended
/// standings at `u64::MAX`, preserves maximum retry waits, and releases seats
/// whenever occupancy ends or quarantine arrives.
fn seats_step_invariants_hold(retired: u64, base_ms: u64, rated_ms: u64) {
    let sk_susp = seats_step::seat_kind_for_standing(true);
    let sk_serv = seats_step::seat_kind_for_standing(false);
    assert(sk_susp is Erasure && sk_serv is Serving);
    let end_fl = seats_step::standing_floor_epoch(true, retired);
    assert(end_fl == u64::MAX);
    if retired < u64::MAX {
        let live_fl = seats_step::standing_floor_epoch(false, retired);
        assert(live_fl == retired + 1u64);
    }
    let zero_cut = seats_step::cut_time_version_nonzero(0u64);
    let pos_cut = seats_step::cut_time_version_nonzero(1u64);
    let d_moved = seats_step::derive_disposition_action(seats_step::DeriveDispositionTag::Moved);
    let d_drop = seats_step::derive_disposition_action(seats_step::DeriveDispositionTag::Dropped);
    let d_serv = seats_step::derive_disposition_action(seats_step::DeriveDispositionTag::ServingOrParked);
    let r_silent = seats_step::seat_refusal_class(seats_step::LogRefusalTag::NotSilent);
    let r_fenced = seats_step::seat_refusal_class(seats_step::LogRefusalTag::NotWriterOrFenced);
    let wait = seats_step::effective_retry_after_ms(base_ms, rated_ms);
    assert(!zero_cut && pos_cut && d_moved is Empty && d_drop is DisposeAtZero && d_serv is ReadState);
    assert(r_silent is NotSilent && r_fenced is NotHeld && wait >= base_ms && wait >= rated_ms);
    let serv_q = seats_step::serves_admitted(true, true);
    let hot_q = seats_step::quarantined_hot_head(false, true);
    let hyg_keep = seats_step::hygiene_releases_seat(false, true, true, false);
    let hyg_q = seats_step::hygiene_releases_seat(false, true, true, true);
    let park_empty = seats_step::sealed_at_park_admitted(true, true, 5u64, 5u64);
    let park_ok = seats_step::sealed_at_park_admitted(true, true, 5u64, 6u64);
    let fence_zero = seats_step::keep_parked_fence_applicable(true, true, 0u64, true, 10u64);
    let fence_ok = seats_step::keep_parked_fence_applicable(true, true, 5u64, true, 10u64);
    let eo_serv = seats_step::erase_only_grant_has_scope(false, true);
    let wn_ok = seats_step::writer_wrote_nothing_status(false, true);
    let loc_ext = seats_step::locate_head_in_pool(false);
    assert(!serv_q && !hot_q && !hyg_keep && hyg_q && !park_empty && park_ok);
    assert(!fence_zero && fence_ok && !eo_serv && !wn_ok && !loc_ext);
}

/// Fence register steps enforce 64-char namespace hex, block reads during pending
/// installation, reject mismatched same-ledger `sealed_below`, and preserve `wrote`
/// state across create-only ensure failures.
fn fences_step_invariants_hold() {
    let hex_ok = fences_step::namespace_hex_len_valid(fences_step::NAMESPACE_HEX_LEN);
    let hex_bad = fences_step::namespace_hex_len_valid(63usize);
    let ns_rt = fences_step::namespace_hex_roundtrip_matches(false);
    let db_rt = fences_step::database_hex_roundtrip_matches(false);
    let rem_active = fences_step::preceding_entry_removable(true);
    let rem_old = fences_step::preceding_entry_removable(false);
    let cut_done = fences_step::disposal_cutover_action(fences_step::CutoverKind::Complete);
    let cut_scan = fences_step::disposal_cutover_action(fences_step::CutoverKind::Scanning);
    let cut_start = fences_step::disposal_cutover_action(fences_step::CutoverKind::RestartOrNone);
    let cyc = fences_step::disposal_cursor_cycle_detected(false);
    let seen = fences_step::disposal_next_cursor_seen(true, true);
    let skip = fences_step::disposal_entry_skipped(true);
    let fin_ok = fences_step::disposal_cutover_finished(false, true);
    let fin_more = fences_step::disposal_cutover_finished(true, true);
    assert(hex_ok && !hex_bad && !ns_rt && !db_rt && !rem_active && rem_old);
    assert(cut_done is Done && cut_scan is ResumeFromCursor && cut_start is StartFromBeginning);
    assert(cyc && seen && skip && fin_ok && !fin_more);
    let inst_pend = fences_step::install_record_admitted(fences_step::InstallRecordKind::Installing);
    let inst_done = fences_step::install_record_admitted(fences_step::InstallRecordKind::Installed);
    let cons_bad = fences_step::current_read_consistent(true, false);
    let swap_op = fences_step::swap_needs_initial_install(false, true, true, true);
    let sb_inv = fences_step::successor_sealed_below_action(true, false);
    let sb_max = fences_step::successor_sealed_below_action(true, true);
    let sb_ins = fences_step::successor_sealed_below_action(false, false);
    let ens_ok = fences_step::ensure_exchange_step(fences_step::ExchangeKind::WrittenOrKept, false);
    let ens_retry = fences_step::ensure_exchange_step(fences_step::ExchangeKind::Unsettled, false);
    let ens_fail = fences_step::ensure_exchange_step(fences_step::ExchangeKind::RefusedOrContended, true);
    let pre_err = fences_step::before_own_write_maps_unavailable(true);
    assert(!inst_pend && inst_done && !cons_bad && !swap_op);
    assert(sb_inv is Invalid && sb_max is MaxCurrentAndProposal && sb_ins is InsertPrevAndUseProposal);
    assert(ens_ok is Done && ens_retry is RetryMarkedWrote && ens_fail == fences_step::EnsureStep::StopFail { wrote: true } && pre_err);
}

/// Host configuration guards enforce positive counts, at least one default
/// compaction thread, bounded OTLP intervals and CA bundles, exact ISO-8601
/// component/fraction rules, and exact non-negative nanosecond splitting.
fn config_step_invariants_hold(parallelism: usize, nanos: i128) {
    let p_zero = config_step::positive_i64(0i64);
    let p_neg = config_step::positive_i64(-1i64);
    let p_ok = config_step::positive_i64(42i64);
    let thr = config_step::default_compaction_threads_for(parallelism);
    assert(p_zero is None && p_neg is None && p_ok == Some(42u64) && thr >= 1usize);
    let is_rd = config_step::analytical_mode_is_reader(config_step::AnalyticalModeTag::StatelessReader);
    let is_rw = config_step::analytical_mode_is_reader(config_step::AnalyticalModeTag::ReadWrite);
    let uri_empty = config_step::analytical_endpoint_text_valid(true, true);
    let uri_query = config_step::analytical_endpoint_parts_valid(true, true, true, false, true, false);
    let otlp_hash = config_step::otlp_uri_valid(true, true, true);
    let otlp_short = config_step::otlp_interval_nanos_valid(999_999u128);
    let otlp_min = config_step::otlp_interval_nanos_valid(config_step::MIN_OTLP_INTERVAL_NANOS);
    let dur_zero = config_step::duration_is_positive(0u64, 0u32);
    let dur_ns = config_step::duration_is_positive(0u64, 1u32);
    let ca_ok = config_step::ca_bundle_size_valid(config_step::MAX_CA_CERT_BYTES);
    let ca_big = config_step::ca_bundle_size_valid(config_step::MAX_CA_CERT_BYTES + 1usize);
    let st_zero = config_step::statement_timeout_kept(true);
    let comp_bad_t = config_step::duration_components_present(true, false, false, false, true);
    let comp_days = config_step::duration_components_present(true, false, false, false, false);
    let sc_0 = config_step::duration_fraction_scale(0usize);
    let sc_1 = config_step::duration_fraction_scale(1usize);
    let sc_9 = config_step::duration_fraction_scale(9usize);
    let fl_def = config_step::flight_sql_presence(false, true);
    let fl_null = config_step::flight_sql_presence(true, true);
    let fl_cfg = config_step::flight_sql_presence(true, false);
    let rat_bad = config_step::ratio_bounds_valid(true, false);
    assert(is_rd && !is_rw && !uri_empty && !uri_query && !otlp_hash && !otlp_short && otlp_min);
    assert(!dur_zero && dur_ns && ca_ok && !ca_big && !st_zero && !comp_bad_t && comp_days);
    assert(sc_0 is None && sc_1 == Some(100_000_000u64) && sc_9 == Some(1u64));
    assert(fl_def is DefaultSettings && fl_null is Unmounted && fl_cfg is Configured && !rat_bad);
    if let Some((s, f)) = config_step::non_negative_duration_nanos_parts(nanos) {
        assert(nanos >= 0i128 && f < 1_000_000_000u32 && s as int * 1_000_000_000 + f as int == nanos as int);
    }
}

/// Standing helpers clamp receipt timestamps non-negatively, forbid ended or
/// unsealed-suspending live heads, enforce monotonic completed-resume versions,
/// and forbid quarantined resuming states on decode.
fn standing_step_invariants_hold(ms: i64, service_retired: u64, comp_ver: u64, head_ver: u64) {
    let cl = standing_step::receipt_key_clamped_millis(ms);
    assert(cl >= 0i64);
    let end_hd = standing_step::live_head_is_ended(true);
    let pl_end = standing_step::live_standing_place_valid(true, false);
    let pl_susp = standing_step::live_standing_place_valid(false, true);
    let pl_ok = standing_step::live_standing_place_valid(false, false);
    assert(end_hd && pl_end is UnexpectedEnded && pl_susp is UnsealedSuspension && pl_ok is Admitted);
    if standing_step::completed_resume_belongs_to_head(true, comp_ver, head_ver) {
        assert(comp_ver <= head_ver);
    }
    let rel_no = standing_step::relied_on_update_needed(false, true);
    let fl_end = standing_step::stand_retired_floor(true, service_retired);
    let fl_live = standing_step::stand_retired_floor(false, service_retired);
    let car_vac = standing_step::carried_optional_matches(false, false);
    let car_diff = standing_step::carried_optional_matches(true, false);
    let rest_no = standing_step::after_restore_changed(false);
    let res_same = standing_step::resuming_for_another_order(true, true);
    let res_other = standing_step::resuming_for_another_order(true, false);
    let mv_none = standing_step::retired_move_matches(false, true);
    let q_ref = standing_step::quarantine_refuses_access(true);
    let enc_def = standing_step::standing_encode_is_empty(true);
    let dec_emp = standing_step::standing_decode_is_empty(true);
    let dec_res_q = standing_step::decoded_resuming_valid(true, true);
    let dec_comp_bad = standing_step::decoded_completed_resume_valid(true, false);
    assert(!rel_no && fl_end == u64::MAX && fl_live == service_retired && car_vac && !car_diff);
    assert(!rest_no && !res_same && res_other && !mv_none && q_ref && enc_def && dec_emp && !dec_res_q && !dec_comp_bad);
}

/// Terminal act steps require exact order/scope/digest/evidence matches, separate
/// split from sealed outcomes, wake post-clearance seats only at retired epochs,
/// and route import-end watches deterministically.
fn terminal_step_invariants_hold(epoch: u64, retired: u64) {
    let decl_bad = terminal_step::declaration_matches_order(true, true, true, true, true, true, false);
    let out_seal = terminal_step::terminal_outcome_kind(terminal_step::TerminalDecisionTag::Sealed);
    let out_split = terminal_step::terminal_outcome_kind(terminal_step::TerminalDecisionTag::Split);
    let out_over = terminal_step::terminal_outcome_kind(terminal_step::TerminalDecisionTag::DroppedOrLost);
    let ask_sp = terminal_step::asked_decision_is_split(true);
    let left_mv = terminal_step::left_this_pool_error(false, false, false, true);
    let left_no = terminal_step::left_this_pool_error(false, false, false, false);
    let drop_bad = terminal_step::drop_outcome_valid(true, false);
    let q_bad = terminal_step::quarantined_drop_scope_matches(true, false);
    let q_ord = terminal_step::quarantined_drop_scope_matches(false, false);
    let dig_bad = terminal_step::terminal_winner_digest_matches(true, false);
    let dig_drop = terminal_step::terminal_winner_digest_matches(false, false);
    assert(!decl_bad && out_seal is Sealed && out_split is Split && out_over is Over && ask_sp);
    assert(left_mv && !left_no && !drop_bad && !q_bad && q_ord && !dig_bad && dig_drop);
    if terminal_step::seat_after_clearance_needed(true, true, epoch, retired) {
        assert(epoch <= retired);
    }
    let imp_unrec = terminal_step::import_end_outcome(terminal_step::ImportWatchTag::Tell, true);
    let imp_unpub = terminal_step::import_end_outcome(terminal_step::ImportWatchTag::Tell, false);
    let imp_fence = terminal_step::import_end_outcome(terminal_step::ImportWatchTag::Fence, false);
    let imp_ret = terminal_step::import_unborn_retired(true);
    let loss_no = terminal_step::loss_failure_is_unsealed(false, false, false);
    let unb_drop = terminal_step::drop_finished_is_unbound_drop(true, false);
    let qe_bad = terminal_step::quarantine_evidence_matches(true, false);
    let held_no = terminal_step::end_unbound_held_by_import(false, true);
    assert(imp_unrec is Unrecorded && imp_unpub is Unpublished && imp_fence is RetireUnborn);
    assert(imp_ret && !loss_no && !unb_drop && !qe_bad && !held_no);
}

/// Fork steps clamp cleanup deadlines to keeper upper bounds without overflow,
/// compute monotonic moving-parent cut frontiers, reject declared-loss images
/// during prepared-fork replay, and select exact fork-reader modes.
fn fork_step_invariants_hold(
    wall_ms: i64,
    hi_ms: i64,
    bound_ms: i64,
    applied_ver: u64,
    inh_ver: Option<u64>,
) {
    if bound_ms >= 0i64 {
        let dl = fork_step::cleanup_deadline_ms(wall_ms, hi_ms, bound_ms);
        let exp = fork_step::fork_edge_expires_at(hi_ms, bound_ms);
        assert(wall_ms <= hi_ms && wall_ms as int + bound_ms as int <= i64::MAX as int
            ==> dl as int == wall_ms as int + bound_ms as int);
        assert(hi_ms as int + bound_ms as int <= i64::MAX as int
            ==> exp as int == hi_ms as int + bound_ms as int);
    }
    let nn = fork_step::non_negative_wall_ms(wall_ms);
    let fr = fork_step::move_fence_cut_frontier(applied_ver, inh_ver);
    let adm = fork_step::move_fence_cut_admitted(applied_ver, fr);
    assert(nn >= 0i64 && fr >= applied_ver && adm);
    let fix_no = fork_step::fork_parent_uses_fixed_head(false, false);
    let fix_mv = fork_step::fork_parent_uses_fixed_head(true, false);
    let disp_cl = fork_step::adopt_disposition_closed(fork_step::ForkDispositionTag::Closed);
    let disp_op = fork_step::adopt_disposition_closed(fork_step::ForkDispositionTag::Open);
    let hd_end = fork_step::adopted_head_is_ended(true);
    let cut_loss = fork_step::prepared_fork_cut_matches(fork_step::ForkCutTag::DeclaredLoss, 1u64, 1u64, 1i64, 1u64, None);
    let cut_hd = fork_step::prepared_fork_cut_matches(fork_step::ForkCutTag::Head, 5u64, 0u64, 0i64, 5u64, None);
    let img_bad = fork_step::prepared_fork_image_matches(true, true, true, true, true, true, false);
    let filt_bad = fork_step::prepared_filtered_image_matches(true, true, true, false);
    let pub_bad = fork_step::published_fork_branch_matches(true, true, true, true, false);
    let cold_bad = fork_step::cold_fork_exact_matches(true, true, true, true, false);
    let lin_bad = fork_step::lineage_child_birth_matches(true, 5u64, 5u64, true, false);
    let rd_seal = fork_step::fork_reader_mode(true, true);
    let rd_mem = fork_step::fork_reader_mode(true, false);
    let rd_act = fork_step::fork_reader_mode(false, true);
    assert(!fix_no && fix_mv && disp_cl && !disp_op && hd_end && !cut_loss && cut_hd);
    assert(!img_bad && !filt_bad && !pub_bad && !cold_bad && !lin_bad);
    assert(rd_seal is SealedEnd && rd_mem is EndedMember && rd_act is ActiveOrCold);
}

} // verus!
