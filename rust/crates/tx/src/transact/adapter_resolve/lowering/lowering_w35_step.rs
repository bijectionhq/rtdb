//! Which rows and entries of a typed batch name their place, until when a row is valid, and which entry names the row of a hold.
//!
//! `verification/verus/w35_c06_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A table is placed by the head or by a define of the batch, and neither takes the other back.
pub open spec fn placed_by(head: bool, defined: bool) -> bool { head || defined }

/// The end of a valid time. One without an end holds until the greatest instant.
pub open spec fn end_of(to: Option<i64>) -> i64 {
    match to { Some(end) => end, None => i64::MAX }
}

}

/// A definition that omits an existing placement must declare Home so the catalog detects the conflict.
pub(super) enum TablePlacement { Unplaced, Home, ByKey }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is ByKey) <==> declared,
    (out is Home) <==> (!declared && head),
    (out is Unplaced) <==> !placed_by(head, declared),
))]
pub(super) fn table_placement(head: bool, declared: bool) -> TablePlacement {
    if declared { TablePlacement::ByKey }
    else if head { TablePlacement::Home }
    else { TablePlacement::Unplaced }
}

/// Whether the rows and entries of a table name their place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed_by(head, defined)))]
pub(super) fn names_place(head: bool, defined: bool) -> bool {
    head || defined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == end_of(to)))]
pub(super) fn valid_end(to: Option<i64>) -> i64 {
    match to {
        Some(end) => end,
        None => i64::MAX,
    }
}

/// The retention-hold copy whose source an entry names. Only an entry of the copies' units names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    of_units ==> out == held,
    !of_units ==> out is None,
))]
pub(super) fn named_source<T>(held: Option<T>, of_units: bool) -> Option<T> {
    if of_units { held } else { None }
}
