//! Cross-step invariants over the pure decision modules carved from `rtdb-typed`
//! (`model`, `bound`, `fence`, `workspace`, `changes/lanes`, `submit/wakeup_lane`) and
//! `rtdb-typed-memory` (`retention`, `ended_rows`, `place_census`, `source`,
//! `submissions`, `decided`).

use crate::bound_step;
use crate::decided_step;
use crate::fence_step;
use crate::lanes_step;
use crate::model_step;
use crate::wakeup_lane_step;
use crate::retention_step;
use crate::source_step;
use crate::submissions_step;
use crate::workspace_step;
use vstd::prelude::*;

verus! {

/// The request was armed and no submission was decided.
/// Only a definite refusal removes its arming on this proposal.
fn definite_refusal_captures_once(deferred: bool, unknown: bool, head: u64) {
    let action = submissions_step::pin_settlement_outcome(false, false, deferred, unknown);
    let remains = match action {
        submissions_step::PinSettlementAction::NoOp => true,
        submissions_step::PinSettlementAction::RefuseRequest => false,
        submissions_step::PinSettlementAction::SettlePrimary |
        submissions_step::PinSettlementAction::SettleNonPrimary => { assert(false); false },
    };
    let record = retention_step::refused_pin_record(true, remains, true, head, head, true);
    assert((record is Capture) == (!deferred && !unknown));
    let retry = retention_step::refused_pin_record(remains, remains, true, head, head, true);
    assert(retry is Unchanged);
}

fn birth_covers_both_clocks(held: i64, parent: Option<i64>) {
    let child = retention_step::child_stamp(Some(held), parent);
    let first = retention_step::extend_family_order(parent, child);
    let second = retention_step::extend_family_order(child, parent);
    assert(first == second);
    if let Some(stamp) = child {
        assert(stamp > held);
        assert(first == Some(stamp));
        assert(parent == Some(stamp) || stamp as int == held as int + 1);
    } else {
        assert(held == i64::MAX);
    }
}

fn expiry_commit_cannot_widen_the_witness(through: i64, prior: Option<i64>, ordered: i64) {
    let plan = retention_step::expiry_plan(1, through, prior, Some(ordered));
    if let retention_step::ExpiryPlan::Commit(witness, stamp) = plan {
        let seen = retention_step::clock_witness(Some(witness), Some(stamp));
        assert(seen == Some(witness));
        assert(witness >= through && (witness == through || prior == Some(witness)));
        assert(stamp > ordered && stamp >= witness);
        assert(stamp == witness || stamp as int == ordered as int + 1);
    } else {
        assert(ordered == i64::MAX);
    }
}

fn a_sibling_can_open_the_window_but_not_advance_the_witness(lower: i64, sibling: i64) {
    let order = retention_step::fresh_time(Some(lower), None, Some(sibling), Some(sibling));
    let allowed = retention_step::window_admits(sibling, Some(sibling));
    assert(allowed);
    proof {
        match order {
            Ok(_) | Err(retention_step::StampRefusal::ClockExhausted) | Err(retention_step::StampRefusal::WindowPending) => {}
        }
    }
    assert(order is Ok);
    if let Ok(stamp) = order {
        assert(stamp >= sibling && stamp >= lower);
        assert(stamp == sibling || stamp == lower);
        let witness = retention_step::clock_witness(Some(lower), Some(stamp));
        assert(witness == Some(lower));
    }
}

fn assigned_time_cannot_advance_physical_expiry(lower: i64, ordered: i64) {
    let seen = retention_step::observed_time(Some(lower), Some(ordered));
    let assigned = retention_step::next_time(Some(lower), Some(ordered));
    let witness = retention_step::clock_witness(Some(lower), assigned);
    assert(witness == Some(lower));
    assert(seen >= ordered && seen >= lower);
    if let Some(at) = assigned {
        assert(at > ordered && at >= seen);
        assert(at as int == ordered as int + 1 || at == lower);
    } else {
        assert(ordered == i64::MAX);
    }
}

/// Model validation rejects out-of-range valid-time modes, enforces non-empty bounded
/// row keys, forbids removing a table lifetime, and forbids binding grouped kept totals.
fn model_validation_and_evolution_invariants_hold(
    raw_mode: i32, dims: u16, id_len: usize, place_len: usize,
) {
    let bad_mode = model_step::valid_mode_from_i32(3);
    let period = model_step::valid_mode_from_bool(true);
    let drop_life = model_step::table_evolution_header_verdict(true, true, true, false, true, true);
    let kept_bound = model_step::total_index_policy_verdict(false, true, false, true, true, true);
    let null_struct = model_step::struct_field_fits(true, true, true, true);
    assert(bad_mode is None);
    assert(period is Period);
    assert(drop_life is LifetimeRemoved);
    assert(kept_bound is GroupedKeptTotalCannotBind);
    assert(!null_struct);
    if model_step::vector_dims_valid(dims) {
        assert(1u16 <= dims && dims <= model_step::MAX_VECTOR_DIMS);
    }
    if model_step::row_key_sizes_valid(id_len, place_len) {
        assert(id_len > 0 && place_len > 0);
    }
    if let Some(tag) = model_step::valid_mode_from_i32(raw_mode) {
        assert(raw_mode == 0 || raw_mode == 1 || raw_mode == 2);
        let _ = tag;
    }
}

/// Bound parent mode round-trips cleanly, exact mode forbids credit/block overlap,
/// and every ledger table key length covers the 32-byte generation prefix.
fn bound_mode_and_ledger_key_invariants_hold(kind: bound_step::LedgerTableKind, raw_whole: u64) {
    let lending_raw = bound_step::parent_mode_to_i64(bound_step::ParentModeTag::Lending);
    let exact_raw = bound_step::parent_mode_to_i64(bound_step::ParentModeTag::Exact);
    let lending_back = bound_step::parent_mode_from_i64(lending_raw);
    let exact_back = bound_step::parent_mode_from_i64(exact_raw);
    let exact_overlap = bound_step::parent_exact_disjoint_ok(bound_step::ParentModeTag::Exact, true);
    let key_len = bound_step::ledger_end_key_length(kind);
    assert(lending_back == Some(bound_step::ParentModeTag::Lending));
    assert(exact_back == Some(bound_step::ParentModeTag::Exact));
    assert(!exact_overlap);
    assert(key_len >= bound_step::GENERATION_PREFIX_LEN);
    if raw_whole > 1u64 {
        let seed = bound_step::seed_whole_from_u64(raw_whole);
        assert(seed is None);
    }
}

/// Fence enrollment deduplication skips no-op updates, and workspace hold adjustments
/// preserve exact unsigned deltas while checked byte arithmetic prevents overflow.
fn fence_and_workspace_accounting_invariants_hold(
    actual: u64, held: u64, a: u64, b: u64,
) {
    let eu = fence_step::enrollment_update_needed(true, true, true);
    assert(!eu);
    let sr = fence_step::seal_receipt_advances(a, a);
    assert(!sr);
    let ol = workspace_step::is_over_limit(0);
    assert(!ol);
    let ta = workspace_step::try_absorb_checked(false, a, b);
    assert(ta is None);
    match workspace_step::hold_set_action(actual, held) {
        workspace_step::HoldSetAction::Shrink(delta) => {
            assert(actual <= held && held - delta == actual);
        }
        workspace_step::HoldSetAction::Grow(delta) => {
            assert(actual > held && held + delta == actual);
        }
    }
    if let Some(sum) = workspace_step::checked_add_u64(a, b) {
        assert(sum as int == a as int + b as int);
    }
}

/// Lane member consume is monotonic, empty retirements are refused, and wakeup gating
/// requires both an effect and at least one source-consuming edit.
fn lane_and_wakeup_gating_invariants_hold(
    after: u64, through: u64, consumes: usize, at: u64,
) {
    let rh = lanes_step::retire_header_valid(true, 0, at);
    assert(!rh);
    let ms = lanes_step::member_sealed_valid(after, after);
    assert(!ms);
    let next_after = lanes_step::member_consume_after(after, through);
    assert(next_after >= after && next_after >= through);
    let ag0 = wakeup_lane_step::arm_is_gated(false, consumes);
    assert(!ag0);
    let ag1 = wakeup_lane_step::arm_is_gated(true, 0);
    assert(!ag1);
    let ic = wakeup_lane_step::interest_check_verdict(false, true, true, true, true, true);
    assert(ic is RangeAndKeyed);
}

/// Retention floor collection never regresses `old`, sealed partial truncation stays
/// strictly above `after`, budget headroom never exceeds available room, and decided
/// coherence refuses zero-through records while next-cut strictly advances position.
fn memory_retention_source_and_decided_invariants_hold(
    old: u64, requested: u64, min_blocker: u64, wakeup: Option<u64>,
    room: u64, ceiling: Option<u64>, charged: u64,
    head: u64, last_time: Option<i64>, time: i64,
) {
    let floor = retention_step::retained_floor_step(old, requested, min_blocker, wakeup);
    assert(floor >= old);
    let repeated = retention_step::retained_floor_step(floor, requested, min_blocker, wakeup);
    assert(repeated == floor);
    let total = source_step::budget_checked_total(charged, room);
    if let Some(held) = total {
        let remaining = source_step::budget_release_keep(held, room);
        assert(remaining as int == charged as int);
    } else {
        assert(charged as int + room as int > u64::MAX as int
            || charged as int + room as int > usize::MAX as int);
    }
    let headroom = source_step::budget_headroom(room, ceiling, charged);
    assert(headroom <= room);
    let dc = decided_step::decided_coherent(true, 0, true, true, false, false, true);
    assert(!dc);
    let pf = decided_step::pin_fence_verdict(true, true, true);
    assert(pf is KeyConflict);
    if let Some(next) = submissions_step::next_cut_position(head, last_time, time) {
        assert(next == head + 1u64);
        let retry = submissions_step::next_cut_position(next, Some(time), time);
        assert(retry is None);
    } else {
        assert(head == u64::MAX || (last_time matches Some(prev) && time <= prev));
    }
    if let Some(cut) = retention_step::sealed_complete_cut(requested, old) {
        assert(cut > old && cut < requested);
    }
}

} // verus!
