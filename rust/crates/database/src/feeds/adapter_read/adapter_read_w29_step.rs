//! Which queries an ordered index answers without the base table, and what such an answer records.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a found place comes before the one chosen so far. `before` compares the two, if one was chosen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> before != Some(false),
        before is None ==> out,
))]
pub(super) fn is_nearest(before: Option<bool>) -> bool {
    match before {
        Some(before) => before,
        None => true,
    }
}

/// Whether a count under a label scope has to be split by its places. A count opens one enclosing interval, so it takes one place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !whole && !rows && places != 1,
))]
pub(super) fn splits_places(whole: bool, rows: bool, places: usize) -> bool {
    !whole && !rows && places != 1
}

/// Whether a page in primary order stays with the primary walk, whose cursors are storage keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> primary && (recorded || resumed),
))]
pub(super) fn keeps_primary_walk(primary: bool, recorded: bool, resumed: bool) -> bool {
    primary && (recorded || resumed)
}

/// Whether an index gives rows in another order than the asked order of ids. One run of ids under a pinned key keeps it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> primary && !single_run,
))]
pub(super) fn leaves_id_order(primary: bool, single_run: bool) -> bool {
    primary && !single_run
}

/// Whether a page only asks if a row is there: one row without a column, from the start, in a history without ancestors.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !ancestry && limit == 1 && bare && !resumed,
        out ==> limit > 0,
))]
pub(super) fn asks_presence(ancestry: bool, limit: usize, bare: bool, resumed: bool) -> bool {
    !ancestry && limit == 1 && bare && !resumed
}

/// Whether a count is left to the typed evaluator. The ranges do not decide it, and it needs either the work cap of a prefix or the
/// inputs of a recorded answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !in_ranges && (capped || (recorded && complete)),
        in_ranges ==> !out,
))]
pub(super) fn needs_evaluator(in_ranges: bool, capped: bool, recorded: bool, complete: bool) -> bool {
    !in_ranges && (capped || (recorded && complete))
}

/// Whether the index entries alone give the erasure obligation of a count, as far as the table and the history tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> recorded && !labelled && !hold && !ancestry,
))]
pub(super) fn obliges_entries(recorded: bool, labelled: bool, hold: bool, ancestry: bool) -> bool {
    recorded && !(labelled || hold || ancestry)
}

/// The position that an entry names itself. Zero says that the entry was written without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> version == 0,
        out matches Some(position) ==> position == version,
))]
pub(super) fn named_position(version: u64) -> Option<u64> {
    if version == 0 { None } else { Some(version) }
}

/// Whether a page goes out as columns. A page that stops inside its section has a cursor that only rows carry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> preferred && !inside,
))]
pub(super) fn answers_columns(preferred: bool, inside: bool) -> bool {
    preferred && !inside
}
