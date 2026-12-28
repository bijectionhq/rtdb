//! Which of two instants of one duty fires first. A duty with no instant is due now.
//!
//! Racing covers name the same duty at different instants, and their join keeps the first one. The order of [`no_later`]
//! and its join make a lawful `rtdb_storage_encoding::algebra::join`, so neither the order in which reports arrive nor how often one
//! repeats decides when the duty fires.
//!
//! `verification/verus/due_report` mounts this file, and link area `due_report` proves `first` equal to Lean
//! `RTDB.Due.Report.minOpt`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::join::{Join, lawful};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A duty due at `a` fires no later than one due at `b`.
// lean-link: due_report = RTDB.Due.Report.keepsLeft
pub open spec fn no_later(a: Option<i64>, b: Option<i64>) -> bool {
    match a {
        None => true,
        Some(at) => match b {
            None => false,
            Some(other) => at <= other,
        },
    }
}

/// The instant that the join of two entries keeps.
// lean-link: due_report = RTDB.Due.Report.minOpt
pub open spec fn first(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    if no_later(a, b) { a } else { b }
}

/// An instant covers every later one.
pub open spec fn toward_firing() -> Join<Option<i64>> {
    Join {
        covers: |a: Option<i64>, b: Option<i64>| no_later(a, b),
        join: |a: Option<i64>, b: Option<i64>| first(a, b),
    }
}

pub proof fn toward_firing_is_lawful()
    ensures lawful(toward_firing()),
{
    reveal(lawful);
}

} // verus!

/// Whether a duty due at `a` fires no later than the same duty due at `b`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == no_later(a, b)))]
pub(super) fn fires_no_later(a: Option<i64>, b: Option<i64>) -> bool {
    match (a, b) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(at), Some(other)) => at <= other,
    }
}
