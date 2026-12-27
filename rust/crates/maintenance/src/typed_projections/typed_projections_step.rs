//! Which publications of index sections the ordered definition checks, and how the registry of definitions is read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Registry read plan for `TypedProjections::maintained_for`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RegistryReadPlan {
    WholeTable,
    Point,
    Skip,
}

/// Whether a publication record carries any section retirement, addition, or backfill to verify.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!retired_empty || !added_empty || has_backfill),
))]
pub fn section_publication_needs_check(
    retired_empty: bool,
    added_empty: bool,
    has_backfill: bool,
) -> bool {
    !retired_empty || !added_empty || has_backfill
}

/// Whether detached-stage overlap checks are needed for a section publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!retiring_empty || !added_empty),
))]
pub fn section_publication_needs_detached_check(
    retiring_empty: bool,
    added_empty: bool,
) -> bool {
    !retiring_empty || !added_empty
}

/// Retiring identities must all be detached, and newly added identities must be disjoint from detached stages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (retiring_subset_detached && added_disjoint_detached),
))]
pub fn section_publication_detached_valid(
    retiring_subset_detached: bool,
    added_disjoint_detached: bool,
) -> bool {
    retiring_subset_detached && added_disjoint_detached
}

/// Selects how `maintained_for` reads the definition registry for an optional target table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WholeTable <==> !has_table,
        out is Point <==> (has_table && has_point),
        out is Skip <==> (has_table && !has_point),
))]
pub fn registry_read_plan(has_table: bool, has_point: bool) -> RegistryReadPlan {
    if !has_table {
        RegistryReadPlan::WholeTable
    } else if has_point {
        RegistryReadPlan::Point
    } else {
        RegistryReadPlan::Skip
    }
}
