//! What the parts of a recorded decision must say of each other.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a declared placement asks of a record.
pub(super) enum Placing {
    /// The table lies there already.
    Stands,
    /// The next effect places the table.
    Records,
    /// A placed table never moves, and none is placed at Home again.
    Refused,
}

/// Whether the settlement of a stage only gives bytes back, and at no time of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (timed || predecessor <= next),
))]
pub(super) fn gives_back(timed: bool, next: u64, predecessor: u64) -> bool {
    !timed && next < predecessor
}

/// Whether an instant had been reached at `time`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> time < instant))]
pub(super) fn is_reached(instant: i64, time: i64) -> bool {
    instant <= time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> same,
        out is Records <==> !same && at_home && !to_home,
))]
pub(super) fn placing(same: bool, at_home: bool, to_home: bool) -> Placing {
    if same {
        Placing::Stands
    } else if at_home && !to_home {
        Placing::Records
    } else {
        Placing::Refused
    }
}

/// Whether a refusal says that a bound is full exactly where it has no headroom.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (full <==> headroom == 0)))]
pub(super) fn tells_room(full: bool, headroom: u64) -> bool {
    full == (headroom == 0)
}

/// Whether every ordinal of an ordered set names one of `length` operations. `greatest` is the last of the set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (greatest matches Some(last) ==> last < length),
))]
pub(super) fn ordinals_fit(greatest: Option<u32>, length: usize) -> bool {
    match greatest {
        Some(last) => (last as usize) < length,
        None => true,
    }
}

/// Whether a frame may count an event as expired: its deadline has come, and the frame ends its row or its version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (deadline <= time && (row_ended || version_erased)),
))]
pub(super) fn expiry_explained(deadline: i64, time: i64, row_ended: bool, version_erased: bool) -> bool {
    deadline <= time && (row_ended || version_erased)
}

/// Whether a result belongs to the operation at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordinal as int == at as int))]
pub(super) fn answers_operation(ordinal: u32, at: usize) -> bool {
    ordinal as usize == at
}

/// Whether a stored put has as many cells as its request, once the identity and the basis stand where the request left them out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stored == cells + (if has_id { 0int } else { 1int }) + (if has_basis { 0int } else { 1int }),
))]
pub(super) fn image_width(stored: usize, cells: usize, has_id: bool, has_basis: bool) -> bool {
    let id: usize = if has_id { 0 } else { 1 };
    let basis: usize = if has_basis { 0 } else { 1 };
    stored >= id + basis && stored - (id + basis) == cells
}

/// Whether a put can be replayed without lowering it. A bound table keeps no index entry, and a request that names a
/// reserved column could stand in for a cell that [`typed_row_width`] counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(bound || reserved)))]
pub(super) fn plain_put(bound: bool, reserved: bool) -> bool {
    !bound && !reserved
}

/// Whether a stored row holds its identity, basis, place and units, its expiry where it has one, its `columns` that are
/// not null, and no other cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stored == 4 + (if expires { 1int } else { 0int }) + columns,
))]
pub(super) fn typed_row_width(stored: usize, expires: bool, columns: usize) -> bool {
    let system: usize = if expires { 5 } else { 4 };
    stored >= system && stored - system == columns
}

/// Nested images must account for every stored member.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored == expected),
))]
pub(super) fn member_width(stored: usize, expected: usize) -> bool {
    stored == expected
}

/// A null field has no stored member. A missing or unequal non-null field refuses the image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some <==> (agrees == None || (agrees == Some(true) && count < usize::MAX))),
        out matches Some(n) ==> n == count + (if agrees == None { 0int } else { 1int }),
))]
pub(super) fn count_field(count: usize, agrees: Option<bool>) -> Option<usize> {
    match agrees {
        None => Some(count),
        Some(false) => None,
        Some(true) => count.checked_add(1),
    }
}

/// Whether a stored index entry is the one that its row asks for. `place` tells whether the entry of a placed table names
/// its row's place, and is none where the table is not placed. An entry holds no cell that was not compared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !expiring && addressed && cells_agree && match place {
        Some(named) => named && width == 4,
        None => width == 3,
    },
))]
pub(super) fn index_entry_agrees(expiring: bool, addressed: bool, width: usize, cells_agree: bool, place: Option<bool>) -> bool {
    let placed = match place {
        Some(named) => named && width == 4,
        None => width == 3,
    };
    !expiring && addressed && cells_agree && placed
}

#[cfg(test)]
mod tests {
    use super::{image_width, index_entry_agrees, plain_put, typed_row_width};

    #[test]
    fn a_plain_put_names_no_bound_table_and_no_reserved_column() {
        assert!(plain_put(false, false));
        assert!(!plain_put(true, false));
        assert!(!plain_put(false, true));
    }

    #[test]
    fn a_stored_row_holds_no_cell_beyond_its_request() {
        assert!(typed_row_width(4, false, 0));
        assert!(typed_row_width(7, true, 2));
        assert!(!typed_row_width(7, false, 2));
        assert!(!typed_row_width(6, true, 2));
        assert!(!typed_row_width(3, false, usize::MAX));
    }

    #[test]
    fn an_index_entry_names_its_place_exactly_where_its_table_is_placed() {
        assert!(index_entry_agrees(false, true, 3, true, None));
        assert!(index_entry_agrees(false, true, 4, true, Some(true)));
        assert!(!index_entry_agrees(false, true, 4, true, None));
        assert!(!index_entry_agrees(false, true, 3, true, Some(true)));
        assert!(!index_entry_agrees(false, true, 4, true, Some(false)));
        assert!(!index_entry_agrees(true, true, 3, true, None));
        assert!(!index_entry_agrees(false, false, 3, true, None));
        assert!(!index_entry_agrees(false, true, 3, false, None));
    }

    #[test]
    fn a_stored_put_adds_only_the_cells_that_its_request_left_out() {
        assert!(image_width(5, 3, false, false));
        assert!(image_width(4, 3, true, false));
        assert!(image_width(4, 3, false, true));
        assert!(image_width(3, 3, true, true));
        assert!(!image_width(4, 3, false, false));
        assert!(!image_width(6, 3, false, false));
        assert!(!image_width(1, 0, false, false));
        assert!(!image_width(1, usize::MAX, false, false));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (equal || (stored_nan && requested_nan)),
))]
pub(super) fn same_float(equal: bool, stored_nan: bool, requested_nan: bool) -> bool {
    equal || (stored_nan && requested_nan)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (principal && retry && fingerprint && evidence),
))]
pub(super) fn receipt_agrees(principal: bool, retry: bool, fingerprint: bool, evidence: bool) -> bool {
    principal && retry && fingerprint && evidence
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordered && matches_submit && match settlement { None => true, Some(refund) => refund && (named || erasure) }),
))]
pub(super) fn manifest_agrees(ordered: bool, matches_submit: bool, settlement: Option<bool>, named: bool, erasure: bool) -> bool {
    ordered && matches_submit && match settlement {
        None => true,
        Some(refund) => refund && (named || erasure),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!requested || (present && writes)),
))]
pub(super) fn maintenance_written(requested: bool, present: bool, writes: bool) -> bool {
    !requested || (present && writes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!adds && ends_only && same_table && !restaged),
))]
pub(super) fn activation_shape(adds: bool, ends_only: bool, same_table: bool, restaged: bool) -> bool {
    !adds && ends_only && same_table && !restaged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named ==> settled),
))]
pub(super) fn applied_staging(named: bool, settled: bool) -> bool {
    !named || settled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordinal && delta),
))]
pub(super) fn add_agrees(ordinal: bool, delta: bool) -> bool {
    ordinal && delta
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!(!operation && !write && !globals && !instants)),
))]
pub(super) fn globals_needed(operation: bool, write: bool, globals: bool, instants: bool) -> bool {
    operation || write || globals || instants
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!closed && !defines),
))]
pub(super) fn direct_batch(closed: bool, defines: bool) -> bool {
    !closed && !defines
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!extra_definition && (!extra_row || closed)),
))]
pub(super) fn lowering_complete(closed: bool, extra_row: bool, extra_definition: bool) -> bool {
    (closed || !extra_row) && !extra_definition
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id && basis && prefix && units && expiry),
))]
pub(super) fn row_header(id: bool, basis: bool, prefix: bool, units: bool, expiry: bool) -> bool {
    id && basis && prefix && units && expiry
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id && basis && row),
))]
pub(super) fn index_cells(id: bool, basis: bool, row: bool) -> bool {
    id && basis && row
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == expected && utc),
))]
pub(super) fn utc_micros(actual: i64, expected: i64, utc: bool) -> bool {
    utc && actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!expiring && schema && table),
))]
pub(super) fn put_target(expiring: bool, schema: bool, table: bool) -> bool {
    !expiring && schema && table
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty && agrees),
))]
pub(super) fn put_interval(empty: bool, agrees: bool) -> bool {
    !empty && agrees
}

#[cfg(test)]
mod replay_tests {
    use super::*;

    #[test]
    fn settlement_requires_a_refund_and_a_source() {
        assert!(manifest_agrees(true, true, None, false, false));
        assert!(manifest_agrees(true, true, Some(true), false, true));
        assert!(!manifest_agrees(true, true, Some(true), false, false));
        assert!(!manifest_agrees(true, true, Some(false), true, false));
        assert!(!applied_staging(true, false));
    }

    #[test]
    fn only_closures_leave_rows_for_model_replay() {
        assert!(lowering_complete(true, true, false));
        assert!(!lowering_complete(false, true, false));
        assert!(!lowering_complete(true, false, true));
        assert!(!direct_batch(true, false));
        assert!(!direct_batch(false, true));
        assert!(!put_target(true, true, true));
        assert!(!put_interval(true, true));
    }

    #[test]
    fn nested_images_count_only_matching_non_null_fields() {
        assert_eq!(count_field(1, None), Some(1));
        assert_eq!(count_field(1, Some(false)), None);
        assert_eq!(count_field(1, Some(true)), Some(2));
        assert_eq!(count_field(usize::MAX, Some(true)), None);
        assert!(member_width(2, 2));
        assert!(!member_width(1, 2));
        assert!(!member_width(3, 2));
    }

    #[test]
    fn direct_cells_require_exact_types_and_links() {
        assert!(same_float(false, true, true));
        assert!(!same_float(false, false, true));
        assert!(!utc_micros(1, 1, false));
        assert!(!index_cells(true, true, false));
        assert!(!row_header(true, true, true, true, false));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && id && routed && marks && visible),
))]
pub(super) fn version_image(table: bool, id: bool, routed: bool, marks: bool, visible: bool) -> bool {
    table && id && routed && marks && visible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (events > 0),
))]
pub(super) fn records_fold(events: usize) -> bool {
    events != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && key),
))]
pub(super) fn same_posting_row(table: bool, key: bool) -> bool {
    table && key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seed && advanced && ledger_only),
))]
pub(super) fn seed_page(seed: bool, advanced: bool, ledger_only: bool) -> bool {
    seed && advanced && ledger_only
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (room && contributor),
))]
pub(super) fn crossing_disclosed(room: bool, contributor: bool) -> bool {
    room && contributor
}

#[cfg(test)]
mod effect_tests {
    use super::*;

    #[test]
    fn folds_and_sweeps_preserve_row_boundaries() {
        assert!(!records_fold(0));
        assert!(records_fold(1));
        assert!(!same_posting_row(false, true));
        assert!(!same_posting_row(true, false));
        assert!(!version_image(true, true, true, true, false));
    }

    #[test]
    fn bound_evidence_accounts_for_every_write() {
        assert!(seed_page(true, true, true));
        assert!(!seed_page(true, true, false));
        assert!(!crossing_disclosed(true, false));
    }
}
