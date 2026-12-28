//! Model validation, schema evolution, bound ledgers and workspace budgets.

use crate::bound_step;
use crate::model_step;
use crate::workspace_step;
use vstd::prelude::*;

verus! {

/// Model validation rejects out-of-range valid-time modes, enforces non-empty bounded
/// row keys, forbids removing a table lifetime, and forbids binding grouped kept totals.
fn model_validation_and_evolution_invariants_hold(
    raw_mode: i32, dims: u16, maximum: u16, id_len: usize, place_len: usize,
) {
    let at_limit = model_step::row_unit_count_valid(64);
    let over_limit = model_step::row_unit_count_valid(65);
    assert(at_limit && !over_limit);
    let bad_mode = model_step::valid_mode_from_i32(3);
    let period = model_step::valid_mode_from_bool(true);
    let drop_life = model_step::table_evolution_header_verdict(true, true, true, false, true);
    let kept_bound = model_step::total_index_policy_verdict(false, true, false, true, true, true);
    let null_struct = model_step::struct_field_fits(true, true, true, true);
    assert(bad_mode is None);
    assert(period is Period);
    assert(drop_life is LifetimeRemoved);
    assert(kept_bound is GroupedKeptTotalCannotBind);
    assert(!null_struct);
    if model_step::vector_dims_valid(dims, maximum) {
        assert(1u16 <= dims && dims <= maximum);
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

/// Workspace hold adjustments preserve exact unsigned deltas while checked byte arithmetic prevents overflow.
fn workspace_accounting_invariants_hold(
    actual: u64, held: u64, a: u64, b: u64,
) {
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

} // verus!
