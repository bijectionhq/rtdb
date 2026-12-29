#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn covered_column_rule(id: bool, retained: bool) -> bool {
    id || retained
}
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
