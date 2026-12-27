//! Which queries the wire can carry, and in what form their staged edits go.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a query can go out with the sealed position of an earlier page.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Continuation {
    Stands,
    /// The query goes on from a cut, and no sealed position is of that cut.
    Unsealed,
    /// There is a sealed position, and the answer has no sections to page.
    Unpaged,
}

/// The form of staged edits.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StagedForm {
    Nothing,
    Series,
    Rows,
    /// Edits of a series beside rows, which no form holds.
    Mixed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The query goes on, and its position is not authenticated.
pub open spec fn unsealed(goes_on: bool, sealed: bool, same_cut: bool) -> bool { goes_on && !(sealed && same_cut) }

}

/// Judges a query that `goes_on` from an earlier page. `same_cut` counts only where there is a `sealed` position, and `paged`
/// says that the shape of the query has sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unsealed <==> unsealed(goes_on, sealed, same_cut),
        out is Unpaged <==> !unsealed(goes_on, sealed, same_cut) && sealed && !paged,
))]
pub(super) fn continuation(goes_on: bool, sealed: bool, same_cut: bool, paged: bool) -> Continuation {
    if goes_on && !(sealed && same_cut) {
        Continuation::Unsealed
    } else if sealed && !paged {
        Continuation::Unpaged
    } else {
        Continuation::Stands
    }
}

/// Whether a description asks for its table and nothing else. The wire has no field for the rest, which would be lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> every_place && every_time && !(filtered || staged || goes_on),
))]
pub(super) fn describes_alone(every_place: bool, every_time: bool, filtered: bool, staged: bool, goes_on: bool) -> bool {
    every_place && every_time && !filtered && !staged && !goes_on
}

/// The form of edits that are `empty` or not, of a `series`, and of `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> empty,
        out is Mixed <==> !empty && series && rows,
        out is Series <==> !empty && series && !rows,
        out is Rows <==> !empty && !series,
))]
pub(super) fn staged_form(empty: bool, series: bool, rows: bool) -> StagedForm {
    if empty {
        StagedForm::Nothing
    } else if !series {
        StagedForm::Rows
    } else if rows {
        StagedForm::Mixed
    } else {
        StagedForm::Series
    }
}

/// Fusion components own their predicates. Other data shapes use the request predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if fused { None } else { Some(predicate) },
))]
pub(super) fn outer_predicate<P>(fused: bool, predicate: P) -> Option<P> {
    if fused { None } else { Some(predicate) }
}

/// An instant series has a mandatory direction. Zero is never emitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if descending { 2i32 } else { 1i32 },
))]
pub(super) fn series_direction(descending: bool) -> i32 {
    if descending { 2 } else { 1 }
}
