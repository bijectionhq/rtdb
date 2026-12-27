//! Which label judges a cell, what a definition may name as its label, and which edits of a series are refused.
//!
//! `verification/verus/w32_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a labelled table may not keep where its label is not the place: sums that outlive the rows they were made of.
pub(super) open spec fn outlives_label(folds_ended: bool, keeps_erased: bool) -> bool { folds_ended || keeps_erased }

/// An end that a row standing at `now` could not have.
pub(super) open spec fn over(end: Option<i64>, now: i64) -> bool { end matches Some(at) && at <= now }

}

/// The label on which a counter is judged. A table governed by place takes that of the add, any other that of the stored row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    by_place ==> out == Some(place),
    !by_place ==> out == stored,
))]
pub(super) fn governing_label<T>(by_place: bool, place: T, stored: Option<T>) -> Option<T> {
    if by_place { Some(place) } else { stored }
}

/// Whether a table may have its label. `named` says whether it is one that an instant series carries, and is `None` without a
/// label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> series && named == Some(false)))]
pub(super) fn series_label_admitted(series: bool, named: Option<bool>) -> bool {
    match named {
        Some(carried) => !series || carried,
        None => true,
    }
}

/// Whether a column may be the label of a table. A total that outlives its rows would show them to a caller who cannot read them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> binary && !outlives_label(folds_ended, keeps_erased)))]
pub(super) fn column_label_admitted(binary: bool, folds_ended: bool, keeps_erased: bool) -> bool {
    binary && !folds_ended && !keeps_erased
}

/// Whether a definition writes anything: another shape, the end of a staged index, or another label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reshapes || staged || relabels))]
pub(super) fn redefines(reshapes: bool, staged: bool, relabels: bool) -> bool {
    reshapes || staged || relabels
}

/// Whether a definition adds a column to a table that the batch already put a row in. Both would have one written position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> added > 0 && put))]
pub(super) fn adds_behind_put(added: usize, put: bool) -> bool {
    added != 0 && put
}

/// Whether an edit of a series carries a label other than its place, where the place is the label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> by_place && !same))]
pub(super) fn series_label_strays(by_place: bool, same: bool) -> bool {
    by_place && !same
}

/// Whether a point of a series states an end that its table does not declare.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !declared && end is Some))]
pub(super) fn undeclared_end(declared: bool, end: Option<i64>) -> bool {
    match end {
        Some(_) => !declared,
        None => false,
    }
}

/// Whether a point of a series is over at the time of its commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> over(end, now)))]
pub(super) fn born_over(end: Option<i64>, now: i64) -> bool {
    match end {
        Some(at) => at <= now,
        None => false,
    }
}
