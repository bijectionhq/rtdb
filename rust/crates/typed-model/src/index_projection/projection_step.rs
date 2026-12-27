//! Index slicing, bounded sample selection, recipe identity and kept group rules.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn needs_slices_rule(valid_time: bool, expires: bool) -> bool {
    valid_time || expires
}

pub open spec fn sample_suffix_rule(kind_integer: bool, instant_timestamp: bool) -> bool {
    kind_integer && instant_timestamp
}

pub open spec fn retain_measure_rule(integer: bool, float: bool, key: bool) -> bool {
    (integer || float) && !key
}

pub open spec fn float_recipe_rule(ordered: bool, spatial: bool, has_float: bool) -> bool {
    (ordered || spatial) && has_float
}

pub open spec fn grouped_residue_rule(groups: usize, sums: usize) -> bool {
    groups > 0 || sums > 0
}

pub open spec fn omit_group_rule(sums: usize, bare_place: bool) -> bool {
    sums == 0 && bare_place
}

pub open spec fn keep_erasure_rule(kept_total: bool, folded_and_kept: bool) -> bool {
    kept_total || folded_and_kept
}

pub open spec fn hash_backfills_rule(non_null: usize) -> bool {
    non_null != 0
}

pub open spec fn covered_column_rule(id: bool, retained: bool) -> bool {
    id || retained
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_slices_rule(valid_time, expires),
))]
pub(crate) fn needs_slices(valid_time: bool, expires: bool) -> bool {
    valid_time || expires
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sample_suffix_rule(kind_integer, instant_timestamp),
))]
pub(crate) fn sample_suffix(kind_integer: bool, instant_timestamp: bool) -> bool {
    kind_integer && instant_timestamp
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retain_measure_rule(integer, float, key),
))]
pub(crate) fn retain_measure(integer: bool, float: bool, key: bool) -> bool {
    (integer || float) && !key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= available, out <= 6, out == available || out == 6,
))]
pub(crate) fn sample_count(available: usize) -> usize {
    if available < 6 { available } else { 6 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> float_recipe_rule(ordered, spatial, has_float),
))]
pub(crate) fn float_recipe(ordered: bool, spatial: bool, has_float: bool) -> bool {
    (ordered || spatial) && has_float
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> grouped_residue_rule(groups, sums),
))]
pub(crate) fn grouped_residue(groups: usize, sums: usize) -> bool {
    groups > 0 || sums > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> omit_group_rule(sums, bare_place),
))]
pub(crate) fn omit_group(sums: usize, bare_place: bool) -> bool {
    sums == 0 && bare_place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> keep_erasure_rule(kept_total, folded_and_kept),
))]
pub(crate) fn keep_erasure(kept_total: bool, folded_and_kept: bool) -> bool {
    kept_total || folded_and_kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> hash_backfills_rule(non_null),
))]
pub(crate) fn hash_backfills(non_null: usize) -> bool {
    non_null != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covered_column_rule(id, retained),
))]
pub(crate) fn covered_column(id: bool, retained: bool) -> bool {
    id || retained
}

/// Spatial predicates need the geometry evaluator even when all referenced fields are retained.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !spatial && all_columns_covered,
))]
pub(crate) fn covered_term(spatial: bool, all_columns_covered: bool) -> bool {
    all_columns_covered && !spatial
}
