//! Which bounds, orders and duplicate checks over a subplan's rows change nothing that their reader sees.
//!
//! An `EXISTS` asks its subquery only whether there is a row, so a `DISTINCT`, a sort or a limit in it can go. A
//! selection above such an operator needs more: another row can pass where the row that a limit keeps does not.
//! `Needed` is what the reader needs, `beneath_selection` what the input of a selection owes to it, and
//! `drops_order` and `drops_limit` say which operators go.
//! `bounds_fuse` says when a row bound over another bound is one bound.
//! `presence_serves` says when a scan need not read the values of a column.
//!
//! Lean `RTDB.Query.OuterJoin` states the first three (`Needed`, `Needed.dropsOrder`, `Needed.dropsLimit`) and
//! `RTDB.Query.Semantics` the fourth (`boundsFuse`). `Semantics` proves that each reader gets what it needs
//! (`distinct_is_dropped`, `a_sort_is_dropped`, `a_dropped_limit_is_enough`, `Enough.select`) and that the one bound
//! keeps the same rows (`fused_bounds`). `RTDB.Query.Aggregates` states the last (`presenceServes`) and proves that a
//! count reads no value (`count_reads_presence`). Verus area `row_need` checks the code, and link area `row_need` proves
//! its contracts equal to the Lean definitions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a scan can give only the presence of a column: some `COUNT` reads it and nothing reads its value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (counted && !valued),
))]
// lean-link: row_need = RTDB.Query.Aggregates.presenceServes
pub fn presence_serves(counted: bool, valued: bool) -> bool { counted && !valued }

/// Only ordinary COUNT can forget the identity of each present argument.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_count && !distinct),
))]
// lean-link: row_need = RTDB.Query.Aggregates.countsPresence
pub fn counts_presence(is_count: bool, distinct: bool) -> bool { is_count && !distinct }

/// A presence read needs a stored column outside the reserved names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (declared && !internal && !metadata),
))]
// lean-link: row_need = RTDB.Query.Aggregates.storedPayload
pub fn stored_payload(declared: bool, internal: bool, metadata: bool) -> bool {
    declared && !(internal || metadata)
}

/// Demand for presence follows a direct column through a projection or a plain COUNT.
/// A computed expression still needs the values of its inputs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if requested { direct } else { None },
))]
// lean-link: row_need = RTDB.Query.Aggregates.presenceSource
pub(crate) fn presence_source<T>(requested: bool, direct: Option<T>) -> Option<T> {
    if requested { direct } else { None }
}

/// A computed argument or a DISTINCT count still needs the original values.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if is_count && !distinct { direct } else { None },
))]
// lean-link: row_need = RTDB.Query.Aggregates.countSource
pub(crate) fn count_source<T>(is_count: bool, distinct: bool, direct: Option<T>) -> Option<T> {
    presence_source(counts_presence(is_count, distinct), direct)
}

/// A scan's own predicates can still need values after every reader above has accepted presence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (requested && !predicate && declared && !internal && !metadata),
))]
// lean-link: row_need = RTDB.Query.Aggregates.scanPresence
pub(crate) fn scan_presence(requested: bool, predicate: bool, declared: bool, internal: bool, metadata: bool) -> bool {
    presence_serves(requested, predicate) && stored_payload(declared, internal, metadata)
}

/// User metadata and fields with the reserved prefix keep their original representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (requested && !predicate && declared && first != Some(b'_') && name@ != "user_metadata"@),
))]
pub(crate) fn scan_field(requested: bool, predicate: bool, declared: bool, first: Option<u8>, name: &str) -> bool {
    scan_presence(requested, predicate, declared, matches!(first, Some(b'_')), name == "user_metadata")
}

/// What the reader of a subplan needs of its rows.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Needed {
    /// Whether there is a row.
    Existence,
    /// Which rows there are, without their number or order.
    RowSet,
    Rows,
}

/// What the reader of a selection needs of the selection's input.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match needed {
        Needed::Existence => Needed::RowSet,
        Needed::RowSet => Needed::RowSet,
        Needed::Rows => Needed::Rows,
    }),
))]
// lean-link: row_need = RTDB.Query.OuterJoin.Needed.beneathSelection
pub fn beneath_selection(needed: Needed) -> Needed {
    match needed {
        Needed::Existence | Needed::RowSet => Needed::RowSet,
        Needed::Rows => Needed::Rows,
    }
}

/// Whether a `DISTINCT` or a sort without a bound goes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !(needed is Rows),
))]
// lean-link: row_need = RTDB.Query.OuterJoin.Needed.dropsOrder
pub fn drops_order(needed: Needed) -> bool {
    match needed {
        Needed::Existence | Needed::RowSet => true,
        Needed::Rows => false,
    }
}

/// Whether a limit goes, where `skips` says that it has an offset and `takes` that its count is surely not zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (needed is Existence && !skips && takes),
))]
// lean-link: row_need = RTDB.Query.OuterJoin.Needed.dropsLimit
pub fn drops_limit(needed: Needed, skips: bool, takes: bool) -> bool {
    match needed {
        Needed::Existence => !skips && takes,
        Needed::RowSet | Needed::Rows => false,
    }
}

/// Whether a bound over a bound is one bound with the offset that one of them has and the outer count: `outer` and
/// `inner` say which of them has an offset, and `counted` that the inner one has a count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!counted && !(outer && inner)),
))]
// lean-link: row_need = RTDB.Query.Semantics.boundsFuse
pub fn bounds_fuse(outer: bool, inner: bool, counted: bool) -> bool {
    !counted && !(outer && inner)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use super::Needed::{Existence, RowSet, Rows};

    #[test]
    fn a_presence_request_follows_only_a_direct_column_that_the_scan_does_not_test() {
        assert_eq!(presence_source(true, Some(11)), Some(11));
        assert_eq!(presence_source(false, Some(11)), None);
        assert_eq!(presence_source::<u32>(true, None), None);
        assert!(scan_presence(true, false, true, false, false));
        assert!(!scan_presence(true, true, true, false, false));
        assert!(!scan_presence(false, false, true, false, false));
        assert!(!scan_presence(true, false, false, false, false));
        assert!(!scan_presence(true, false, true, true, false));
        assert!(!scan_presence(true, false, true, false, true));
    }

    #[test]
    fn a_reserved_name_cannot_be_retyped_as_a_presence_column() {
        let accepts = |name: &str| scan_field(true, false, true, name.as_bytes().first().copied(), name);
        assert!(accepts("user_metadata_suffix"));
        assert!(!accepts("user_metadata"));
        assert!(!accepts("_id"));
        assert!(accepts("é"));
    }

    #[test]
    fn only_a_direct_ordinary_count_propagates_its_column_id() {
        assert_eq!(count_source(true, false, Some(9)), Some(9));
        assert_eq!(count_source(true, true, Some(9)), None);
        assert_eq!(count_source(false, false, Some(9)), None);
        assert_eq!(count_source::<u32>(true, false, None), None);
    }

    #[test]
    fn only_a_plain_count_can_use_a_stored_payloads_presence() {
        assert!(counts_presence(true, false));
        assert!(!counts_presence(true, true));
        assert!(!counts_presence(false, false));
        assert!(stored_payload(true, false, false));
        assert!(!stored_payload(false, false, false));
        assert!(!stored_payload(true, true, false));
        assert!(!stored_payload(true, false, true));
    }

    #[test]
    fn a_limit_goes_only_where_nothing_between_it_and_the_exists_can_refuse_its_row() {
        assert!(drops_limit(Existence, false, true));
        assert!(!drops_limit(beneath_selection(Existence), false, true));
        assert!(!drops_limit(Existence, true, true) && !drops_limit(Existence, false, false));
        assert!(!drops_limit(Rows, false, true));
    }

    #[test]
    fn an_order_goes_unless_the_rows_themselves_are_read() {
        assert_eq!([Existence, RowSet, Rows].map(drops_order), [true, true, false]);
        assert_eq!([Existence, RowSet, Rows].map(beneath_selection), [RowSet, RowSet, Rows]);
    }

    #[test]
    fn fused_bounds_keep_the_rows_of_the_two() {
        let rows: Vec<usize> = (0..6).collect();
        let slice = |rows: &[usize], offset: Option<usize>, fetch: Option<usize>| -> Vec<usize> {
            rows.iter().copied().skip(offset.unwrap_or(0)).take(fetch.unwrap_or(usize::MAX)).collect()
        };
        let bounds = [None, Some(0), Some(2), Some(9)];
        for (outer, fetch) in bounds.into_iter().flat_map(|outer| bounds.map(|fetch| (outer, fetch))) {
            for (inner, count) in bounds.into_iter().flat_map(|inner| bounds.map(|count| (inner, count))) {
                if !bounds_fuse(outer.is_some(), inner.is_some(), count.is_some()) { continue; }
                assert_eq!(slice(&slice(&rows, inner, count), outer, fetch), slice(&rows, outer.or(inner), fetch));
            }
        }
    }
}

/// Presence propagates under the output identity of a direct copy, even when it renames the source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if lowered { Some(output) } else { None },
))]
pub(crate) fn lowered_output_step<T>(lowered: bool, output: T) -> Option<T> {
    if lowered { Some(output) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_direct_copy_reports_its_output_only_for_a_lowered_source() {
    assert_eq!(lowered_output_step(false, 7), None);
    assert_eq!(lowered_output_step(true, 7), Some(7));
}
