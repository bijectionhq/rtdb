//! Cross-step invariants over the pure decision modules carved from query (`snapshot`),
//! query::operators (`keys::batch`, `batch_join`), lang (`functions::arithmetic`),
//! and plan (`catalog`, `rules::decorrelate`).

use crate::arithmetic_step;
use crate::AggregateOp;
use crate::batch_join_step;
use crate::batch_keys_step;
use crate::catalog_step;
use crate::decorrelate_step;
use crate::join_push::{self, JoinKind};
use crate::snapshot_step;
use vstd::prelude::*;

verus! {

/// Snapshot consensus and catalog visibility refuse conflicting non-shared OIDs, hide tables
/// awaiting their first definition, and keep system relations read-only.
fn snapshot_consensus_and_visibility_hold(
    prev_oid: i32, next_oid: i32, schema_len: usize, table_len: usize,
    writes_in_db: bool, untyped_writable: bool,
) {
    let shared_step = snapshot_step::merge_partition_oid(Some(prev_oid), next_oid, true);
    let local_step = snapshot_step::merge_partition_oid(Some(prev_oid), next_oid, false);
    let (seen, reached) = snapshot_step::awaits_definition_step(false, false, false);
    let awaits = snapshot_step::awaits_definition_verdict(seen, reached);
    let absent_mode = snapshot_step::stored_binding_mode(true, awaits, false);
    let sys_writable = snapshot_step::relation_writable(writes_in_db, true, untyped_writable);
    let oid_bytes = snapshot_step::relation_oid_lookup_bytes(schema_len, table_len);
    assert(shared_step == snapshot_step::OidStep::ReturnImmediate(next_oid));
    if prev_oid == next_oid {
        assert(local_step == snapshot_step::OidStep::Accept(next_oid));
    } else {
        assert(local_step == snapshot_step::OidStep::Conflict);
    }
    assert(awaits);
    assert(absent_mode is Absent);
    assert(!sys_writable);
    assert(oid_bytes >= snapshot_step::RELATION_OID_RESERVE_OVERHEAD || oid_bytes == usize::MAX);
}

/// Batch key guards bound admission growth within `batch_len`, keep empty `Positions` at base
/// overhead, and ensure `select_keys` compaction only runs without a column projection.
fn batch_keys_bounds_and_admission_hold(
    admitted: usize, batch_len: usize, row_size: usize, entry_size: usize,
    previous: usize, current_len: usize,
) {
    let next = batch_keys_step::next_admitted_capacity(admitted, batch_len);
    let zero_pos = batch_keys_step::positions_allocation_bound(0, row_size, entry_size);
    let proj_compact = batch_keys_step::use_select_keys_compaction(true, true);
    let direct_with_uri = batch_keys_step::direct_decoded_eligible(false, true, true);
    let idx = batch_keys_step::identify_row_index(previous, None, current_len);
    if batch_len == 0 {
        assert(next == 0);
    } else {
        assert(1 <= next && next <= batch_len);
    }
    assert(zero_pos == Some(batch_keys_step::POSITIONS_BASE_OVERHEAD));
    assert(!proj_compact);
    assert(!direct_with_uri);
    match idx {
        Some(v) => { assert(v as int == previous as int + current_len as int); }
        None => { assert(previous as int + current_len as int > usize::MAX as int); }
    }
}

/// Batch join dispatch keeps negative spill thresholds spilling, suppresses probe errors only on
/// empty non-preserving builds, and enforces `i32::MAX` row limits on spilled partitions.
fn batch_join_dispatch_and_spill_bounds_hold(
    rows: usize, acc: usize, batch_len: usize, span_end: usize,
) {
    let spill_neg = batch_join_step::build_exceeds_spill_threshold(rows, -1);
    let anti_alone = batch_join_step::reads_probe_alone(true, false);
    let anti_ignore = batch_join_step::probe_error_ignored_on_empty_build(0, anti_alone);
    let inner_ignore = batch_join_step::probe_error_ignored_on_empty_build(0, false);
    let anti_mode = batch_join_step::probe_membership_mode(true, true);
    let semi_mode = batch_join_step::probe_membership_mode(false, true);
    let kept_init = batch_join_step::kept_rows_step(span_end, span_end, true, 0);
    let fit = batch_join_step::disk_join_rows_fit_i32(acc, batch_len);
    let swapped = batch_join_step::gather_side_order(true);
    let normal = batch_join_step::gather_side_order(false);
    assert(spill_neg);
    assert(anti_alone && !anti_ignore && inner_ignore);
    assert(anti_mode is AntiHashBuckets);
    assert(semi_mode is HashBuckets);
    assert(kept_init is InitSpan);
    assert(swapped == [1usize, 0usize] && normal == [0usize, 1usize]);
    match fit {
        Some(total) => { assert(total <= i32::MAX as usize && total as int == acc as int + batch_len as int); }
        None => { assert(acc as int + batch_len as int > i32::MAX as int); }
    }
}

/// Arithmetic guards clear the sign bit on half-float `ABS`, clamp rounding exponents to
/// `[-308, 308]`, and normalize timestamp subsecond nanoseconds into `[0, 10^9)`.
fn arithmetic_rounding_and_calendar_bounds_hold(bits: u16, scale: i128, ticks: i64) {
    let abs_bits = arithmetic_step::half_float_sign_bits(bits, true);
    let neg_bits = arithmetic_step::half_float_sign_bits(bits, false);
    let plan = arithmetic_step::round_scale_plan(scale);
    let (secs, nanos) = arithmetic_step::calendar_shift_subsecond_nanos(ticks, arithmetic_step::TickScale::Millisecond);
    let domain_err = arithmetic_step::float_range_verdict(true, false, false, false);
    let zero_arity = arithmetic_step::arity_one_or_two(0);
    assert((abs_bits & arithmetic_step::HALF_SIGN_MASK) == 0u16);
    assert((neg_bits & 0x7fffu16) == (bits & 0x7fffu16));
    assert(0 <= nanos && nanos < arithmetic_step::NANOS_PER_SECOND);
    assert((secs as int) * 1_000_000_000 + (nanos as int) == (ticks as int) * 1_000_000);
    assert(domain_err is OutOfDomain);
    assert(zero_arity is Invalid);
    match plan {
        arithmetic_step::RoundScalePlan::UnderflowZero => { assert(scale < -308); }
        arithmetic_step::RoundScalePlan::Scaled { exp1, exp2, non_positive, within_near_scale } => {
            assert(-308i32 <= exp1 && exp1 <= 308i32 && 0i32 <= exp2 && exp2 <= 308i32);
            assert(exp1 as int + exp2 as int == if scale <= 616 { scale as int } else { 616 });
            let near = arithmetic_step::round_takes_direct_path(non_positive, within_near_scale, 0x42f0_0000_0000_0000);
            let below = arithmetic_step::round_takes_direct_path(non_positive, within_near_scale, 0x42ef_ffff_ffff_ffff);
            assert(near == (scale <= 0));
            assert(below == (scale <= 22));
            assert((near || below) ==> exp2 == 0);
        }
    }
}

/// Catalog guards reject empty or reserved column names, block cross-database references inside a
/// transaction, and partition table and field match counts into missing/unique/ambiguous.
fn catalog_resolution_and_scope_guards_hold(
    database_exists: bool, match_count: usize, field_count: usize,
) {
    let empty_col = catalog_step::user_column_name_valid(true, false);
    let reserved_col = catalog_step::user_column_name_valid(false, true);
    let cross_db = catalog_step::three_part_database_check(true, false, database_exists);
    let two_part_tx = catalog_step::two_part_checks_database(true, database_exists);
    let table_v = catalog_step::table_match_verdict(match_count);
    let schema_v = catalog_step::schema_lookup_verdict(true, true);
    let found_action = catalog_step::reached_table_action(false, true);
    let linear = catalog_step::schema_uses_linear_dup_check(field_count);
    assert(!empty_col && !reserved_col);
    assert(cross_db is CrossDbInTransaction);
    assert(!two_part_tx);
    assert(schema_v is Ambiguous);
    assert(found_action is RecordFoundAndDrainPassed);
    assert(linear <==> field_count <= catalog_step::LINEAR_SCHEMA_DUP_LIMIT);
    match table_v {
        catalog_step::MatchVerdict::NotFound => { assert(match_count == 0); }
        catalog_step::MatchVerdict::Unique => { assert(match_count == 1); }
        catalog_step::MatchVerdict::Ambiguous => { assert(match_count >= 2); }
    }
}

/// The missing-key result agrees with the catalog entry of the projected operator.
fn keyed_collection_matches_catalog<F>(
    op: &AggregateOp<F>, groups_empty: bool, unordered: bool, filtered: bool, distinct: bool,
    projected: u32, output: u32,
) {
    let id = op.id();
    let result = decorrelate_step::keyed_collection_empty(op, groups_empty, unordered, filtered, distinct, projected, output);
    let eligible = groups_empty && !filtered && !distinct && projected == output;
    assert(result == Some(decorrelate_step::EmptyCollection::Null) <==> (eligible && id is ArrayAgg));
    assert(result == Some(decorrelate_step::EmptyCollection::EmptyList) <==> (eligible && unordered && id is VecAgg));
}

/// The singleton rewrite puts the non-extended side first and excludes cardinality checks.
/// The remaining guards bound the product, protect fallible columns and balance group references.
fn decorrelate_bounds_and_lift_safety_hold(
    outer_count: usize, inner_count: usize, open_count: usize, closed_count: usize, kind: JoinKind,
) {
    let prod_ok = decorrelate_step::singleton_outer_product_ok(outer_count, inner_count);
    let both_sides = decorrelate_step::singleton_outer_inputs(JoinKind::Full, outer_count, inner_count, open_count);
    let inputs = decorrelate_step::singleton_outer_inputs(kind, outer_count, inner_count, open_count);
    let extends_left = join_push::extends_side(kind, true);
    let extends_right = join_push::extends_side(kind, false);
    let lifted = decorrelate_step::lifted_join(Some(open_count));
    let fallible_lift = decorrelate_step::settle_lifted_allowed(false, true, true);
    let balanced = decorrelate_step::respects_groups_balanced(open_count, closed_count);
    let non_pos_fetch = decorrelate_step::positive_fetch_rows(0);
    let widen_exact = decorrelate_step::widen_nullable_action(true, false);
    let widen_reject = decorrelate_step::widen_nullable_action(false, false);
    assert(both_sides is None);
    assert(inputs is Some <==> (extends_left != extends_right && !(kind is Single)));
    if let Some((preserved, supplied, condition)) = inputs {
        assert(preserved == (if extends_left { inner_count } else { outer_count }));
        assert(supplied == (if extends_left { outer_count } else { inner_count }));
        assert(condition == open_count);
    }
    assert(lifted == (JoinKind::Inner, Some(open_count)));
    assert(!fallible_lift);
    assert(balanced <==> open_count == closed_count);
    assert(!non_pos_fetch);
    assert(widen_exact is Keep && widen_reject is Reject);
    if prod_ok {
        proof {
            let eff: int = if inner_count >= 1 { inner_count as int } else { 1int };
            assert((outer_count as int) * eff <= decorrelate_step::MAX_SINGLETON_PRODUCT as int);
        }
    }
}

} // verus!
