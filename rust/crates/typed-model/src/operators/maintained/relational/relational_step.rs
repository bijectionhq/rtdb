//! Pure, self-contained Verus-verified decision steps for `typed/src/maintained/relational.rs`.
//!
//! Kept free of crate-internal imports so both Cargo Verus and
//! `verification/verus/typed_fold_core_steps` mount this file directly.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Entry gate for `MaintainedRelation::apply_batch` and `MaintainedTree::apply_batch`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BatchGate {
    Poisoned,
    Run,
}

/// Multiplicity verdict for one projected intermediate group (`project_intermediate_group`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MultiplicityVerdict {
    FixedOne,
    Copies(i64),
    Invalid,
}

/// Validates top-level `RelationSpec` bounds in `MaintainedRelation::with_kinds`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (steps_len <= max_relationships && measures_len > 0 && group_limit > 0 && distinct_limit > 0),
))]
pub fn spec_limits_valid(
    steps_len: usize,
    max_relationships: usize,
    measures_len: usize,
    group_limit: usize,
    distinct_limit: usize,
) -> bool {
    steps_len <= max_relationships && measures_len > 0 && group_limit > 0 && distinct_limit > 0
}

/// Validates join key count for one `JoinStepSpec`: non-equi requires 0 keys, equi requires `1..=max_join_keys`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        non_equi ==> (out <==> keys_len == 0),
        !non_equi ==> (out <==> (keys_len >= 1 && keys_len <= max_join_keys)),
))]
pub fn join_step_keys_valid(non_equi: bool, keys_len: usize, max_join_keys: usize) -> bool {
    if non_equi {
        keys_len == 0
    } else {
        keys_len >= 1 && keys_len <= max_join_keys
    }
}

/// Validates a relation ordinal referenced at `step_idx`: left keys and `require_present` allow
/// `0..=step_idx`; cross-side `on_predicate` allows `0..=step_idx + 1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !allows_right ==> (out <==> col_relation <= step_idx),
        allows_right ==> (out <==> (col_relation <= step_idx || (step_idx < usize::MAX && col_relation == step_idx + 1))),
))]
pub fn join_col_relation_valid(col_relation: usize, step_idx: usize, allows_right: bool) -> bool {
    if col_relation <= step_idx {
        true
    } else {
        allows_right && step_idx < usize::MAX && col_relation == step_idx + 1
    }
}

/// Validates that `relation` is emitted downstream: base relation 0 is always emitted,
/// while joined relations must use `Inner` or `Left` mode.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (relation == 0 || is_inner_or_left),
))]
pub fn emitted_relation_valid(relation: usize, is_inner_or_left: bool) -> bool {
    relation == 0 || is_inner_or_left
}

/// Validates `DecimalSum` scale against `MAX_DECIMAL_PRECISION`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> scale <= max_precision,
))]
pub fn decimal_scale_valid(scale: u8, max_precision: u8) -> bool {
    scale <= max_precision
}

/// Validates `PartnerScope` assignment for a join step: `Complete` is always admitted,
/// while `ProbedKeys` requires an equi-join with no `on_predicate` and direct right columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !is_probed ==> out,
        is_probed ==> (out <==> (!non_equi && !has_on_predicate && all_right_columns)),
))]
pub fn probed_scope_admitted(
    is_probed: bool,
    non_equi: bool,
    has_on_predicate: bool,
    all_right_columns: bool,
) -> bool {
    if !is_probed {
        true
    } else {
        !non_equi && !has_on_predicate && all_right_columns
    }
}

/// Entry gate checking whether an operator is already poisoned before applying a batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Poisoned <==> poisoned,
        out is Run <==> !poisoned,
))]
pub fn apply_batch_gate(poisoned: bool) -> BatchGate {
    if poisoned {
        BatchGate::Poisoned
    } else {
        BatchGate::Run
    }
}

/// Updates poisoned state after a batch answer: failed answers poison the operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_failed,
))]
pub fn next_poisoned(is_failed: bool) -> bool {
    is_failed
}

/// Whether every relation ordinal present in a batch lies strictly below `relation_count`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match max_rel {
            None => true,
            Some(rel) => rel < relation_count,
        },
))]
pub fn batch_relations_in_range(max_rel: Option<usize>, relation_count: usize) -> bool {
    match max_rel {
        None => true,
        Some(rel) => rel < relation_count,
    }
}

/// Whether a join stage can be skipped because neither side carries a delta.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (left_empty && right_empty),
))]
pub fn skip_join_stage(left_empty: bool, right_empty: bool) -> bool {
    left_empty && right_empty
}

/// Tier-2 `ProbedKeys` admission for one left delta item: zero-weight or unkeyed items pass;
/// a non-zero keyed item must lie in the tracked key set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (weight == 0 || !has_key || key_in_scope),
))]
pub fn probed_key_admitted(weight: i64, has_key: bool, key_in_scope: bool) -> bool {
    weight == 0 || !has_key || key_in_scope
}

/// Positive weight multiplier `max(|weight|, 1)` used to charge transient join fanout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        weight == 0 ==> out == 1u64,
        weight > 0 ==> out == weight as u64,
        weight < 0 && weight > i64::MIN ==> out == (-weight) as u64,
        weight == i64::MIN ==> out == (i64::MAX as u64) + 1,
))]
pub fn fanout_weight_factor(weight: i64) -> u64 {
    if weight == i64::MIN {
        (i64::MAX as u64) + 1
    } else if weight < 0 {
        (-weight) as u64
    } else if weight == 0 {
        1u64
    } else {
        weight as u64
    }
}

/// Checked byte addition for retained and transient memory accounting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        a <= u64::MAX - b ==> (out matches Some(sum) && sum == a + b),
        a > u64::MAX - b ==> out is None,
))]
pub fn checked_add_budget(a: u64, b: u64) -> Option<u64> {
    if a <= u64::MAX - b {
        Some(a + b)
    } else {
        None
    }
}

/// Deducts `cost` from `remaining` fanout/memory budget, returning `None` if `cost > remaining`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        cost <= remaining ==> (out matches Some(left) && left == remaining - cost),
        cost > remaining ==> out is None,
))]
pub fn budget_deduct(remaining: u64, cost: u64) -> Option<u64> {
    if cost <= remaining {
        Some(remaining - cost)
    } else {
        None
    }
}

/// Two-pass group update selector: negative weights run in the retraction pass, positive weights
/// in the insertion pass, and zero weights are skipped in both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        weight == 0 ==> !out,
        weight < 0 ==> (out <==> negative_pass),
        weight > 0 ==> (out <==> !negative_pass),
))]
pub fn group_pass_matches(weight: i64, negative_pass: bool) -> bool {
    if weight == 0 {
        false
    } else if negative_pass {
        weight < 0
    } else {
        weight > 0
    }
}

/// Whether an empty relation emits a global zero/null group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (group_by_empty && empty_global),
))]
pub fn emits_empty_global(group_by_empty: bool, empty_global: bool) -> bool {
    group_by_empty && empty_global
}

/// Whether `used_bytes` stays within the operator's configured `max_bytes` bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> used_bytes <= max_bytes,
))]
pub fn memory_within_bound(used_bytes: u64, max_bytes: u64) -> bool {
    used_bytes <= max_bytes
}

/// Whether an intermediate nesting depth lies within `max_depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> depth <= max_depth,
))]
pub fn intermediate_depth_valid(depth: usize, max_depth: usize) -> bool {
    depth <= max_depth
}

/// Validates structural invariants of an `IntermediateSpec::Query` before building its child node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            max_rows > 0
            && dim_len == group_by_len
            && meas_len == spec_meas_len
            && !(counted && group_by_len == 0 && empty_global)
            && (!counted || has_copies_col)
        ),
))]
pub fn query_intermediate_valid(
    max_rows: usize,
    dim_len: usize,
    group_by_len: usize,
    meas_len: usize,
    spec_meas_len: usize,
    counted: bool,
    empty_global: bool,
    has_copies_col: bool,
) -> bool {
    if max_rows == 0 || dim_len != group_by_len || meas_len != spec_meas_len {
        return false;
    }
    if counted && group_by_len == 0 && empty_global {
        return false;
    }
    !counted || has_copies_col
}

/// Validates structural invariants of an `IntermediateSpec::UnionAll`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (max_rows > 0 && branches_len >= 2 && branches_len <= max_branches),
))]
pub fn union_intermediate_valid(
    max_rows: usize,
    branches_len: usize,
    max_branches: usize,
) -> bool {
    max_rows > 0 && branches_len >= 2 && branches_len <= max_branches
}

/// Decides multiplicity for a projected intermediate group: uncounted rows always have weight 1,
/// while counted rows require an `Int64` `"copies"` value `>= 1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is FixedOne <==> !counted,
        out is Copies <==> (counted && is_int64 && value >= 1),
        out matches MultiplicityVerdict::Copies(n) ==> n == value,
        out is Invalid <==> (counted && (!is_int64 || value < 1)),
))]
pub fn counted_multiplicity(counted: bool, is_int64: bool, value: i64) -> MultiplicityVerdict {
    if !counted {
        MultiplicityVerdict::FixedOne
    } else if is_int64 && value >= 1 {
        MultiplicityVerdict::Copies(value)
    } else {
        MultiplicityVerdict::Invalid
    }
}

/// Validates group key and measure arities in `project_intermediate_group`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (key_len == dim_len && meas_len == meas_name_len),
))]
pub fn project_group_arities_match(
    key_len: usize,
    dim_len: usize,
    meas_len: usize,
    meas_name_len: usize,
) -> bool {
    key_len == dim_len && meas_len == meas_name_len
}

/// Validates that a decimal measure value's scale fits within the target `DecimalSum` scale.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> value_scale <= target_scale,
))]
pub fn decimal_measure_fits(value_scale: u8, target_scale: u8) -> bool {
    value_scale <= target_scale
}

/// Validates that a `MaintainedTree`'s leaf sources form a non-empty contiguous `0..source_count` range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (source_count > 0 && all_match_index),
))]
pub fn tree_sources_contiguous(source_count: usize, all_match_index: bool) -> bool {
    source_count > 0 && all_match_index
}
