//! Cross-step invariants over the pure state-machine decision modules carved from
//! `rtdb-session` (`statement_read`, `connection/attached_connection`),
//! `rtdb-unit-store` (`cache`), `rtdb-database` (`replica`, `read_progress`),
//! `rtdb-cell` (`decide`, `head_access`, `lifecycle/acts/birth`), and
//! `rtdb-erasure` (`passes/erasure/swap`).

use crate::attached_connection_step;
use crate::birth_step;
use crate::cache_step;
use crate::decide_step;
use crate::head_access_step;
use crate::read_progress_step;
use crate::replica_step;
use crate::statement_read_step;
use crate::swap_step;
use vstd::prelude::*;

verus! {

/// Reading only the selected fact gives the same answer as reading all three.
fn selective_arrow_binding_matches_full_binding(
    kind: statement_read_step::ArrowFieldKind, track: bool, admit: bool, plain: bool,
    positive: bool, collection: bool, tracked: bool, logical: bool,
) {
    let check = statement_read_step::column_check(kind, track, admit, plain, positive);
    let full = statement_read_step::arrow_column_bindable(
        kind, track, admit, plain, positive, collection, tracked, logical,
    );
    let selective = statement_read_step::arrow_column_bindable(
        kind, track, admit, plain, positive,
        matches!(check, statement_read_step::ColumnCheck::Collection) && collection,
        matches!(check, statement_read_step::ColumnCheck::Tracked) && tracked,
        matches!(check, statement_read_step::ColumnCheck::Logical) && logical,
    );
    assert(selective == full);
}

/// Statement-read decisions refuse DML and excess parameter hints on COPY queries,
/// reject foreign exact cuts, forbid union/run columns in direct Arrow binding,
/// and enforce metadata/nullability/scalar rules on tracked and collection fields.
fn statement_read_step_invariants_hold(hint_count: usize, param_count: usize) {
    let dml = statement_read_step::copy_query_admitted(true, 0usize, 0usize);
    let over = statement_read_step::copy_query_admitted(false, 2usize, 1usize);
    let ok_copy = statement_read_step::copy_query_admitted(false, 1usize, 2usize);
    assert(dml is DmlNotAllowed && over is TooManyParameterTypes && ok_copy is Admitted);
    if hint_count <= param_count {
        let adm = statement_read_step::copy_query_admitted(false, hint_count, param_count);
        assert(adm is Admitted);
    }
    let ac_idle = statement_read_step::autocommit_idle(true, true);
    let ac_busy = statement_read_step::autocommit_idle(true, false);
    let act_ab = statement_read_step::returning_error_action(true);
    let act_fail = statement_read_step::returning_error_action(false);
    let cut_def = statement_read_step::exact_cut_route(false, false);
    let cut_for = statement_read_step::exact_cut_route(true, false);
    let cut_pin = statement_read_step::exact_cut_route(true, true);
    assert(ac_idle && !ac_busy && act_ab is Abandon && act_fail is FailTransaction);
    assert(cut_def is DefaultRead && cut_for is ForeignDatabase && cut_pin is PinnedExact);
    let has_c = statement_read_step::arrow_batch_has_columns(1usize);
    let no_c = statement_read_step::arrow_batch_has_columns(0usize);
    let plain_ok = statement_read_step::binds_arrow_field_plain(true, true, true);
    let plain_meta = statement_read_step::binds_arrow_field_plain(false, true, true);
    let col_no = statement_read_step::arrow_collections_admitted(false, false, true);
    let col_tr = statement_read_step::arrow_collections_admitted(true, false, true);
    let union_col = statement_read_step::arrow_column_bindable(
        statement_read_step::ArrowFieldKind::UnsupportedUnionOrRun, true, true, true, true, true, true, true,
    );
    let list_col = statement_read_step::arrow_column_bindable(
        statement_read_step::ArrowFieldKind::List, false, false, true, false, false, false, false,
    );
    let fix_zero = statement_read_step::arrow_column_bindable(
        statement_read_step::ArrowFieldKind::FixedSizeList, false, false, true, false, false, false, false,
    );
    let tb_ext = statement_read_step::tracked_byte_arg_ok(true, true, true);
    let psr_no = statement_read_step::plain_scalar_runs_ok(true, false, true);
    let br_ok = statement_read_step::byte_run_column_ok(true, true, true, true, true);
    let pfl_bad = statement_read_step::plain_float_list_ok(true, true, false, true);
    let leaf_u = statement_read_step::plain_collection_leaf_ok(true, true, true);
    let ts_ext = statement_read_step::tracked_scalar_ok(statement_read_step::TrackedScalarKind::KnownExtension, false, false, false);
    let ts_bad = statement_read_step::tracked_scalar_ok(statement_read_step::TrackedScalarKind::Unsupported, true, true, true);
    assert(has_c && !no_c && plain_ok && !plain_meta && !col_no && col_tr);
    assert(!union_col && list_col && !fix_zero && !tb_ext && !psr_no && br_ok && !pfl_bad && !leaf_u && ts_ext && !ts_bad);
}

/// Attached-connection steps enforce writable checks across node/db/auth, reject
/// mismatched restored tokens, issue snapshot tokens only to unrestricted session
/// readers, and hide unauthorized databases in await tokens.
fn attached_connection_step_invariants_hold(mapped: usize) {
    let mw_ok = attached_connection_step::may_write_admitted(true, true, true);
    let mw_no = attached_connection_step::may_write_admitted(true, false, true);
    let tok_rej = attached_connection_step::restored_token_rejected(true, false);
    let tok_ok = attached_connection_step::restored_token_rejected(true, true);
    let iss_wire = attached_connection_step::caller_issues_snapshot_token(false, true, true, true);
    let iss_sess = attached_connection_step::caller_issues_snapshot_token(true, true, true, true);
    let sel_rest = attached_connection_step::selector_source_kind(true, true);
    let sel_exp = attached_connection_step::selector_source_kind(false, true);
    let sel_asof = attached_connection_step::selector_source_kind(false, false);
    let lk_else = attached_connection_step::lookup_receipt_source(true);
    let lk_own = attached_connection_step::lookup_receipt_source(false);
    let reop_no = attached_connection_step::reopen_continues_admitted(true, false);
    let insp_lin = attached_connection_step::inspection_is_linearizable(false, false);
    let insp_cap = attached_connection_step::inspection_is_linearizable(true, false);
    let aw_abs = attached_connection_step::await_token_db_visibility(false, true, true);
    let aw_hid = attached_connection_step::await_token_db_visibility(true, false, false);
    let aw_rd = attached_connection_step::await_token_db_visibility(true, false, true);
    let enc_emp = attached_connection_step::encoded_await_token_present(true, mapped);
    let open_reop = attached_connection_step::check_open_vacant_reopen(false, true, true);
    let open_occ = attached_connection_step::check_open_vacant_reopen(false, false, true);
    let sub_chk = attached_connection_step::submission_basis_checks_attachment(true, true);
    let sched_own = attached_connection_step::scheduled_placement_mode(true);
    let sched_tgt = attached_connection_step::scheduled_placement_mode(false);
    let lost_lin = attached_connection_step::log_sql_lost_placement(true, true);
    let lost_nonlin = attached_connection_step::log_sql_lost_placement(false, true);
    assert(mw_ok && !mw_no && tok_rej && !tok_ok && !iss_wire && iss_sess);
    assert(sel_rest is RestoredToken && sel_exp is ExplicitSelector && sel_asof is AsOfTime);
    assert(lk_else is Elsewhere && lk_own is OwnLedger && !reop_no && insp_lin && !insp_cap);
    assert(aw_abs is Absent && aw_hid is Hidden && aw_rd is Readable && !enc_emp);
    assert(open_reop && !open_occ && sub_chk && sched_own is SessionOwn && sched_tgt is AdmitTarget);
    assert(lost_lin && !lost_nonlin);
}

/// Cache steps preserve slice/range bounds without overflow, clamp latency,
/// throughput, and merge gaps to their policy intervals, and keep EWMA updates
/// strictly bounded between old and new samples.
fn cache_step_invariants_hold(micros: u64, len: u64, latency: u64, old: u64, sample: u64) {
    let part = cache_step::is_partial_slice(4usize, 8usize);
    let whole = cache_step::is_partial_slice(8usize, 8usize);
    assert(part && !whole);
    if let Some((s, e)) = cache_step::subslice_bounds(10usize, 20usize, 2usize, 15usize) {
        assert(s == 12usize && e == 25usize && s <= e);
    }
    let bad_sub = cache_step::subslice_bounds(10usize, 20usize, 15usize, 10usize);
    let bad_rng = cache_step::checked_range_length(10u64, 5u64, 20u64);
    let ok_rng = cache_step::checked_range_length(4u64, 10u64, 20u64);
    assert(bad_sub is None && bad_rng is None && ok_rng == Some(6usize));
    let dl_no = cache_step::decoded_lease_here(true, false, true);
    let pub_no = cache_step::decoded_lease_should_publish(true, false);
    let fl = cache_step::scan_micros_floor(micros);
    let sm = cache_step::is_small_scan_sample(cache_step::SMALL_SCAN_BYTES);
    let lg = cache_step::is_small_scan_sample(cache_step::SMALL_SCAN_BYTES + 1usize);
    let cl = cache_step::clamp_latency_sample(micros);
    let rt = cache_step::scan_rate_sample(len, micros, latency);
    let ew = cache_step::ewma_step(old, sample);
    let mg = cache_step::merge_gap_bytes(cl, rt);
    let sp = cache_step::same_logical_pool(true, true);
    let kr_bad = cache_step::scan_known_range_valid(0u64, 25u64, 20u64);
    assert(!dl_no && !pub_no && fl >= 1u64 && sm && !lg);
    assert(cl >= cache_step::MIN_LATENCY_MICROS && cl <= cache_step::MAX_LATENCY_MICROS);
    assert(rt >= cache_step::MIN_BYTES_PER_MS && rt <= cache_step::MAX_BYTES_PER_MS);
    assert(mg >= cache_step::MIN_MERGE_GAP_BYTES && mg <= cache_step::MAX_MERGE_GAP_BYTES);
    assert((old <= sample ==> (old <= ew && ew <= sample)) && (sample <= old ==> (sample <= ew && ew <= old)));
    assert(sp && !kr_bad);
}

/// Replica steps validate push batches in priority order, keep push feed capacity
/// at least 1, coalesce monotonically without overflow, and require non-lapsed
/// asked claims before skipping renewal.
fn replica_step_invariants_hold(cap: usize, total: u64, skipped: u64, pos: u64, min_cut: u64) {
    let pb_z = replica_step::push_batch_validation(0u64, true, true);
    let pb_f = replica_step::push_batch_validation(5u64, false, true);
    let pb_i = replica_step::push_batch_validation(5u64, true, false);
    let pb_v = replica_step::push_batch_validation(5u64, true, true);
    assert(pb_z is ZeroLsn && pb_f is ForeignCut && pb_i is InvalidProof && pb_v is Valid);
    let rej_db = replica_step::push_rejection_check(false, true, 5u64, true);
    let rej_ok = replica_step::push_rejection_check(true, true, 5u64, true);
    assert(rej_db matches Some(replica_step::PushRejectionTag::DatabaseMismatch) && rej_ok is None);
    let fc = replica_step::push_feed_capacity(cap);
    let sk = replica_step::coalesced_skipped_add(total, skipped);
    assert(fc >= 1usize && sk >= total && sk >= skipped);
    let rep_seg = replica_step::coalesce_replaces_latest(true, true, false, 1u64, 10u64);
    let rep_old = replica_step::coalesce_replaces_latest(true, true, true, 5u64, 10u64);
    let adm_ok = replica_step::applied_head_admits(true, pos, min_cut);
    let adm_none = replica_step::applied_head_admits(false, pos, min_cut);
    let wc_end = replica_step::wait_cut_ready(true, false);
    let cc_lap = replica_step::claimed_covers_position(true, true, true, true);
    let fol_reg = replica_step::replica_following(true, false);
    let mb_hit = replica_step::mask_backoff_hit_ceiling(5000u64, Some(1000u64), 5000u64);
    let mb_dup = replica_step::mask_backoff_hit_ceiling(5000u64, Some(5000u64), 5000u64);
    let pub_flt = replica_step::publish_follows_tail(false, true);
    let adv_eq = replica_step::hint_should_advance(pos, pos);
    let ab_fen = replica_step::target_catch_up_aborts(true, false);
    let pf_no = replica_step::progress_fenced_ends(true, false);
    assert(rep_seg && !rep_old && (adm_ok <==> pos >= min_cut) && !adm_none && wc_end && !cc_lap);
    assert(!fol_reg && mb_hit && !mb_dup && !pub_flt && !adv_eq && ab_fen && !pf_no);
}

/// Read-progress steps stop waiting on fixed or ended/faulted replicas, prioritize
/// `erased_since_basis` in `page_loss`, keep combined floors monotonic, and enforce
/// exact ancestor retirement comparison.
fn read_progress_step_invariants_hold(meta_floor: u64, series_floor: u64, retired: u64, read_through: u64) {
    let ch_same = read_progress_step::replica_progress_changed(5u64, false, 5u64, false);
    let ch_end = read_progress_step::replica_progress_changed(5u64, false, 5u64, true);
    let r_adv = read_progress_step::replica_can_advance(false, false);
    let r_end = read_progress_step::replica_can_advance(true, false);
    let cp_fix = read_progress_step::cut_progress_can_advance(read_progress_step::CutProgressKind::Fixed, false, false);
    let cp_att = read_progress_step::cut_progress_can_advance(read_progress_step::CutProgressKind::Attachment, true, true);
    let wait_no = read_progress_step::cut_admit_should_wait(true, false, true);
    let obs_yes = read_progress_step::observes_watched_place(true, true, false);
    let obs_no = read_progress_step::observes_watched_place(false, true, false);
    let ctrl_z = read_progress_step::control_has_progress(0usize);
    let rtr_no = read_progress_step::router_place_observed(false, true);
    let tw_wit = read_progress_step::applied_touch_wakes(false, false, true);
    let tw_pl = read_progress_step::applied_touch_wakes(false, true, true);
    let fl = read_progress_step::gaps_floor_version(meta_floor, series_floor);
    let pl_er = read_progress_step::page_loss_from_tag(true, read_progress_step::PageLossKindTag::Other);
    let pl_none = read_progress_step::page_loss_from_tag(false, read_progress_step::PageLossKindTag::Other);
    let rpe_no = read_progress_step::read_past_erase_retries(false, true);
    let anc_none = read_progress_step::ancestor_retired_past_read(None, Some(read_through));
    let anc_some = read_progress_step::ancestor_retired_past_read(Some(retired), Some(read_through));
    assert(!ch_same && ch_end && r_adv && !r_end && !cp_fix && cp_att && !wait_no);
    assert(obs_yes && !obs_no && !ctrl_z && !rtr_no && tw_wit && !tw_pl);
    assert(fl >= meta_floor && fl >= series_floor && (pl_er matches Some(read_progress_step::PageLossTag::Erased)) && pl_none is None);
    assert(!rpe_no && !anc_none && (anc_some <==> retired > read_through));
}

/// Decide steps map places and head stages bijectively, reject non-segment
/// predecessors and uncertified attestations, and compute saturating uncovered
/// frontiers without underflow.
fn decide_step_invariants_hold(base: u64) {
    let ha_end = decide_step::place_head_at(decide_step::PlaceTag::EndedNoMove);
    let ha_mv = decide_step::place_head_at(decide_step::PlaceTag::EndedMoved);
    let ha_wr = decide_step::place_head_at(decide_step::PlaceTag::Writer);
    let ha_hr = decide_step::place_head_at(decide_step::PlaceTag::Here);
    let ha_pk = decide_step::place_head_at(decide_step::PlaceTag::Parked);
    let st_h = decide_step::head_stage_tag(decide_step::HeadKindTag::Hot);
    let st_c = decide_step::head_stage_tag(decide_step::HeadKindTag::Cold);
    let st_e = decide_step::head_stage_tag(decide_step::HeadKindTag::End);
    assert(ha_end is Ended && ha_mv is OtherPool && ha_wr is OtherWriter && ha_hr is Here && ha_pk is Parked);
    assert(st_h is Hot && st_c is Cold && st_e is End);
    let ps_no = decide_step::parked_segment_owned(false, true);
    let wp_no = decide_step::wake_permit_reaches(false, true);
    let nm_no = decide_step::names_members_predecessor_admitted(false, true);
    let ls_no = decide_step::loss_successor_matches(true, false, true);
    let cl_not = decide_step::certified_loss_check(false, true);
    let cl_att = decide_step::certified_loss_check(true, false);
    let cl_ok = decide_step::certified_loss_check(true, true);
    let sq_no = decide_step::sealed_by_quorum_covered(false, true);
    let kgn_yes = decide_step::keepers_gave_nothing_code(false, true);
    let rs_pool = decide_step::replaced_stands_kind(false, true);
    let rs_ref = decide_step::replaced_stands_kind(true, true);
    let rs_sil = decide_step::replaced_stands_kind(true, false);
    let lc_none = decide_step::loss_covers_base(false, false);
    let fr = decide_step::loss_uncovered_frontier(base);
    assert(!ps_no && !wp_no && !nm_no && !ls_no && cl_not is NotDeclaredLoss && cl_att is OtherAttestation && cl_ok is Admitted);
    assert(!sq_no && kgn_yes && rs_pool is OtherPool && rs_ref is Refuted && rs_sil is SilentUnlisted && lc_none);
    assert(base > 0u64 ==> fr == base - 1u64);
    assert(base == 0u64 ==> fr == 0u64);
}

/// Head-access steps reject `Ended` standing on live heads, prioritize signed
/// births for version lines, require class/terms/writer agreement on signed
/// bindings, and verify head/pool/generation on route confirmation.
fn head_access_step_invariants_hold(in_force: u64, current_floor: u64) {
    let fs_end = head_access_step::feed_standing_kind(head_access_step::StandingFeedInput::Ended);
    let fs_q = head_access_step::feed_standing_kind(head_access_step::StandingFeedInput::Quarantined);
    let ol_b = head_access_step::observed_line_source(true, head_access_step::HeadLineKind::EndWithoutRoot);
    let ol_n = head_access_step::observed_line_source(false, head_access_step::HeadLineKind::EndWithoutRoot);
    let eh_ok = head_access_step::enrollment_head_verdict(true, false);
    let eh_ne = head_access_step::enrollment_head_verdict(false, true);
    let eh_err = head_access_step::enrollment_head_verdict(false, false);
    let jh_end = head_access_step::judged_head_outcome(true, true, false, false);
    let jh_unk = head_access_step::judged_head_outcome(false, false, true, false);
    let jh_err = head_access_step::judged_head_outcome(false, false, false, false);
    let of_no = head_access_step::owner_feed_name_matches(false, false, true);
    let of_ok = head_access_step::owner_feed_name_matches(true, false, false);
    let foreign = head_access_step::archive_owner(1, 0);
    let matching = head_access_step::counter_owner(0, 0, 9, 9);
    let wrong_db = head_access_step::counter_owner(0, 0, 9, 10);
    let hot = head_access_step::installed_owner_head(true, in_force);
    let cold = head_access_step::installed_owner_head(false, in_force);
    assert(!foreign && matching && !wrong_db && hot == Some(in_force) && cold is None);
    let rc_no = head_access_step::route_changes_should_hold(false, true);
    let before = head_access_step::held_offset(5, 4, 3);
    let last = head_access_step::held_offset(5, 7, 3);
    let spent = head_access_step::held_offset(5, 8, 3);
    let at_floor = head_access_step::held_refusal(5, 7, head_access_step::HeldRefusal::Expired(8));
    let another = head_access_step::held_refusal(5, 7, head_access_step::HeldRefusal::Ahead);
    let one = head_access_step::remaining_interest(2);
    let none = head_access_step::remaining_interest(1);
    assert(before is None && last == Some(2usize) && spent is None);
    assert(!at_floor && !another && one == Some(1usize) && none is None);
    let ask = head_access_step::idle_request(false, 2, 4, 4, 5);
    let stale = head_access_step::idle_advance(4, Some(4));
    let final_try = head_access_step::idle_retry(true, 4, 5);
    let exhausted = head_access_step::idle_retry(true, 5, 5);
    let zero = head_access_step::idle_reply(5, Ok::<i64, ()>(0));
    let partial = head_access_step::idle_reply(0, Ok::<i64, ()>(0));
    assert(ask && !stale && final_try == Some(5usize) && exhausted is None);
    assert(zero == head_access_step::IdleReply::<()>::Mark(5, 0) && partial is MissingPosition);
    let sb_no = head_access_step::sealed_binding_uses_terminal(true, false);
    let qe_yes = head_access_step::quarantine_end_excuses(false, true);
    let af = head_access_step::archive_floor_raises(in_force, current_floor);
    let db = head_access_step::FloorCut { position: current_floor, time: None };
    let cap = head_access_step::FloorCut { position: in_force, time: Some(1) };
    let fork = head_access_step::FloorCut { position: in_force, time: Some(2) };
    let retired = head_access_step::incarnation_floor(db, Some(cap), Some(fork));
    let live = head_access_step::incarnation_floor(db, None, Some(fork));
    let earlier = head_access_step::predecessor_descends(in_force, current_floor);
    assert(retired.position == live.position);
    assert(earlier ==> (retired == cap && live == fork));
    assert(!earlier ==> (retired == db && live == db));
    let un_no = head_access_step::unnamed_belongs_to_database(false, false);
    let sg_bad = head_access_step::signed_binding_terms_valid(true, true, false);
    let rt_bad = head_access_step::route_confirmation_matches(true, true, true, false);
    let pf_no = head_access_step::pool_feed_matches_pool(true, false);
    assert(fs_end is None && fs_q matches Some(head_access_step::FeedStandingTag::Quarantined));
    assert(ol_b is SignedBirth && ol_n is None && eh_ok is Disposed && eh_ne is NotDisposed && eh_err is PropagateError);
    assert(jh_end is ReadEnded && jh_unk is Unknown && jh_err is PropagateError && !of_no && of_ok);
    assert(!rc_no && !sb_no && qe_yes && (af <==> in_force > current_floor) && !un_no && !sg_bad && !rt_bad && !pf_no);
}

/// Birth steps require fresh first-claim unbound names for `Fresh` admission,
/// reject self-forks and timeless filtered forks, require every prepared-record
/// field to match, and block prepare whenever discard/end owns the reservation.
fn birth_step_invariants_hold() {
    let ba_fr = birth_step::birth_admission_kind(true, false);
    let ba_rp = birth_step::birth_admission_kind(true, true);
    let ct_no = birth_step::clear_unbound_timer_needed(true, false);
    let pw_ok = birth_step::post_birth_wake_needed(true, true);
    let bh_lost = birth_step::bound_head_kind(birth_step::StandingBoundTag::Lost);
    let sp_ig = birth_step::standing_publish_ignores_error(false, true);
    let fb_cl = birth_step::finish_birth_conflict_returns_false(false, true);
    let ia_hid = birth_step::inherited_access_kind(birth_step::AttachmentAccessTag::ClosedOrAbsent);
    let fp_same = birth_step::fork_precheck(true, true, false);
    let fp_time = birth_step::fork_precheck(false, true, false);
    let fp_ok = birth_step::fork_precheck(false, false, false);
    let pr_bad = birth_step::prepared_record_matches(true, true, true, true, true, true, false);
    let pc_no = birth_step::prepared_conflict_is_fork(false, true);
    let fd_act = birth_step::fork_disposition_blocks_prepare(birth_step::ForkDispositionTag::Active);
    let fd_exp = birth_step::fork_disposition_blocks_prepare(birth_step::ForkDispositionTag::Expired);
    let ub_over = birth_step::unborn_error_kind(birth_step::UnbornTag::Over);
    let ud_att = birth_step::undiscarded_error_kind(birth_step::UndoneTag::Attached);
    assert(ba_fr is Fresh && ba_rp is Replay && !ct_no && pw_ok && bh_lost is Lost);
    assert(sp_ig && fb_cl && ia_hid is Hidden && fp_same is SameDatabase && fp_time is MissingCutTime && fp_ok is Admitted);
    assert(!pr_bad && !pc_no && !fd_act && fd_exp && ub_over is LifecycleConflict && ud_att is AttachSelected);
}

/// Swap steps raise closed floors strictly, clamp tight leases below the chosen
/// attempt lease, reject non-positive lease deadlines, classify keyring settlement
/// deterministically, and refuse non-terminal repair targets.
fn swap_step_invariants_hold(short_s: u64, long_s: u64, tight_s: u64, target_page: u32, page_count: u32) {
    let hi_eq = swap_step::closed_swap_higher(10u64, 10u64);
    let cov_eq = swap_step::closed_floor_covers_generation(10u64, 10u64);
    let ls_sh = swap_step::lease_duration_select(false, short_s, long_s);
    let ls_lg = swap_step::lease_duration_select(true, short_s, long_s);
    let cl = swap_step::tight_lease_clamp(tight_s, ls_sh);
    let mr_no = swap_step::margin_spent_retries(true);
    let fd_sw = swap_step::failed_attempt_discards(false, true);
    let nl_z = swap_step::natural_lease_positive(0i64);
    let nl_ok = swap_step::natural_lease_positive(42i64);
    let rs_conf = swap_step::ring_settled_outcome(swap_step::KeyringRegionTag::Live, false);
    let rs_live = swap_step::ring_settled_outcome(swap_step::KeyringRegionTag::Live, true);
    let pub_ret = swap_step::publisher_ring_admitted(true);
    let db_un = swap_step::discard_claim_bucket(false, true);
    let db_sh = swap_step::discard_claim_bucket(true, true);
    let db_rt = swap_step::discard_claim_bucket(true, false);
    let rt_ok = swap_step::repair_target_terminal(target_page, page_count, false);
    let rt_succ = swap_step::repair_target_terminal(target_page, page_count, true);
    let sa_send = swap_step::swap_admission_from_before(true);
    let sa_reb = swap_step::swap_admission_from_before(false);
    let sk_no = swap_step::sketch_object_eligible(true, false);
    assert(!hi_eq && cov_eq && ls_sh == short_s && ls_lg == long_s && cl <= tight_s && cl <= ls_sh);
    assert(!mr_no && !fd_sw && nl_z is None && nl_ok == Some(42u64));
    assert(rs_conf is HomeConflict && rs_live is OkLive && !pub_ret);
    assert(db_un is UnsealedObject && db_sh is PunctureShared && db_rt is RetireRing);
    assert((rt_ok <==> target_page < page_count) && !rt_succ && sa_send is Send && sa_reb is Rebuild && !sk_no);
}

} // verus!
