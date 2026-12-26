//! What a created table declares, which rows share a batch, and which bound of valid time is the writer's own.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A bound at the time of the resolution has no literal: it stands for the time of the writer.
pub open spec fn literal(at: i64, resolved_at: i64) -> Option<i64> {
    if at == resolved_at { None } else { Some(at) }
}

/// Whether a table is placed, and whether it states a schema.
pub open spec fn declarations(home: bool, no_columns: bool) -> (bool, bool) {
    (!home, !no_columns)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == declarations(home, no_columns),
))]
pub(super) fn declared(home: bool, no_columns: bool) -> (bool, bool) {
    (!home, !no_columns)
}

/// Whether a table was created before the index edit at `edit`, after `after` such edits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> after > edit,
))]
pub(super) fn created_before(after: usize, edit: usize) -> bool {
    after <= edit
}

/// Whether the caller has to name an entity by its id: no put of the same write does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (put || named),
))]
pub(super) fn is_unnamed(put: bool, named: bool) -> bool {
    !put && !named
}

/// A row joins the batch before it only within one table and one valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && same_valid),
))]
pub(super) fn joins_batch(same_table: bool, same_valid: bool) -> bool {
    same_valid && same_table
}

/// Whether a column of a document is a cell of its row. The id names the row, and an undefined value says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (id || undefined),
))]
pub(super) fn states_cell(id: bool, undefined: bool) -> bool {
    !(id || undefined)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == literal(at, resolved_at),
))]
pub(super) fn literal_bound(at: i64, resolved_at: i64) -> Option<i64> {
    if at != resolved_at { Some(at) } else { None }
}
