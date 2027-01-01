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

/// Only placement by a column other than the id requires a separate locality value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match column {
        Some((name, false)) => Some(name),
        Some((_, true)) | None => None,
    },
))]
pub(super) fn separate_locality<T>(column: Option<(T, bool)>) -> Option<T> {
    match column {
        Some((name, is_id)) => if is_id { None } else { Some(name) },
        None => None,
    }
}

/// Every occurrence advances the final use, but only a naming put replaces the id.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(slot).0 == at,
        final(slot).1 == if put is Some { put } else { old(slot).1 },
))]
pub(super) fn record_use<T>(slot: &mut (usize, Option<T>), at: usize, put: Option<T>) {
    slot.0 = at;
    if put.is_some() { slot.1 = put; }
}

/// Earlier occurrences need a copy so the final occurrence can take ownership.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (at != last),
))]
pub(super) fn final_use(at: usize, last: usize) -> bool {
    at == last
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if empty { None } else { Some(group) },
))]
pub(super) fn nonempty_group<T>(empty: bool, group: T) -> Option<T> {
    if empty { None } else { Some(group) }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Removal<L, V> {
    DeletePlaced(L, V),
    Delete(V),
    ErasePlaced(L),
    Erase,
}

/// A delete keeps the valid interval. Both operations preserve a known locality.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Removal::DeletePlaced(l, v) => locality == Some(l) && valid == Some(v),
        Removal::Delete(v) => locality is None && valid == Some(v),
        Removal::ErasePlaced(l) => locality == Some(l) && valid is None,
        Removal::Erase => locality is None && valid is None,
    },
))]
pub(super) fn removal<L, V>(locality: Option<L>, valid: Option<V>) -> Removal<L, V> {
    match (locality, valid) {
        (Some(l), Some(v)) => Removal::DeletePlaced(l, v),
        (None, Some(v)) => Removal::Delete(v),
        (Some(l), None) => Removal::ErasePlaced(l),
        (None, None) => Removal::Erase,
    }
}
