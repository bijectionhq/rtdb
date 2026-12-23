//! What a data call may ask beyond the right that bound it: every place, a guard over every place, and a table's layout.
//!
//! The Verus area `place_authority` proves over these functions that a caller without the writer epoch reads every place
//! only when it may read every row, and guards every place only when it may also write and span.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the principal of a call holds on its database.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Held {
    pub(super) reads: bool,
    pub(super) writes: bool,
    pub(super) spans: bool,
    pub(super) hands_off: bool,
    /// No label hides a row from the principal.
    pub(super) every_row: bool,
}

/// Whether a call may read every place. `at_epoch` says that it names a writer epoch, which the delivery check confirms.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at_epoch || (held.reads && held.every_row))))]
pub(super) fn reads_every_place(at_epoch: bool, held: Held) -> bool {
    at_epoch || (held.reads && held.every_row)
}

/// How a Submit guards the places that it read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Guard {
    /// The writer epoch or a stated place admits the guard.
    Plain,
    Spanned,
    Refused,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Plain == (!every || at_epoch),
        out is Spanned == (every && !at_epoch && held.writes && held.spans && held.reads && held.every_row),
))]
pub(super) fn guard(every: bool, at_epoch: bool, held: Held) -> Guard {
    if !every || at_epoch {
        Guard::Plain
    } else if held.writes && held.spans && reads_every_place(false, held) {
        Guard::Spanned
    } else {
        Guard::Refused
    }
}

/// Whether a publication part may hold its guards. A part has no spanned guard.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!every || at_epoch)))]
pub(super) fn part_guards(every: bool, at_epoch: bool) -> bool {
    !every || at_epoch
}

/// Whether a call may describe a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held.hands_off || (at_epoch && held.writes))))]
pub(super) fn describes(at_epoch: bool, held: Held) -> bool {
    held.hands_off || (at_epoch && held.writes)
}
