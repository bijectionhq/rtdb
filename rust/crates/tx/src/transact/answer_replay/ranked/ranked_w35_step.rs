//! Which stored versions a replay of a ranked read takes, by which points it finds them, and at which position each was written.
//!
//! `verification/verus/w35_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The position that the version itself names, or else that of the transaction of its event.
pub open spec fn position_of(written: Option<u64>, transaction: Option<i64>) -> Option<u64> {
    match (written, transaction) {
        (Some(position), _) => Some(position),
        (None, Some(id)) => if id >= 0 { Some(id as u64) } else { None },
        (None, None) => None,
    }
}

}

/// Whether a version counts: it is of the present table of its name, and the reader sees it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!predates && visible)))]
pub(super) fn is_admitted(predates: bool, visible: bool) -> bool {
    !predates && visible
}

/// Whether a range asks for one row: its key names a place, and it ends directly after that key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!has_place || !is_point)))]
pub(super) fn names_row(has_place: bool, is_point: bool) -> bool {
    has_place && is_point
}

/// The position at which a version was written. An event without a position of the log has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == position_of(written, transaction)))]
pub(super) fn row_position(written: Option<u64>, transaction: Option<i64>) -> Option<u64> {
    match written {
        Some(position) => Some(position),
        None => match transaction {
            Some(id) => if id < 0 { None } else { Some(id as u64) },
            None => None,
        },
    }
}
