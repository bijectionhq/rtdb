//! What an answer says of a retry key: whether it decides the key, closes it for good, or leaves it open.
//!
//! `verification/verus/w37_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An answer without what it carries.
#[derive(Clone, Copy)]
pub(super) enum Told {
    Applied,
    Validated,
    /// A durable refusal.
    Recorded,
    /// A refusal of one send.
    Unrecorded,
}

/// What the answer to the original says, once another request is known to hold its key.
pub(super) enum Recovered {
    Excluded,
    Decided,
    Open,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The answer holds for every send. A refusal of one send does so where another request holds the key.
pub(super) open spec fn settled(told: Told, taken: bool) -> bool {
    told is Applied || told is Recorded || told is Unrecorded && taken
}

pub(super) open spec fn closed_for_good(told: Told, late: bool) -> bool { told is Recorded && late }

}

/// Whether an answer holds for every send of its request. `taken` says that another request holds the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> settled(told, taken)))]
pub(super) fn settles(told: Told, taken: bool) -> bool {
    match told {
        Told::Applied | Told::Recorded => true,
        Told::Unrecorded => taken,
        Told::Validated => false,
    }
}

/// Whether the answer to a closing request keeps the original out for good. `late` says that it came after its window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> closed_for_good(told, late)))]
pub(super) fn closes(told: Told, late: bool) -> bool {
    match told {
        Told::Recorded => late,
        Told::Applied | Told::Validated | Told::Unrecorded => false,
    }
}

/// What the original learns. `closed` says that the key itself refuses it, which only an earlier settlement can cause.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Excluded <==> closed,
    out is Decided <==> !closed && settled,
))]
pub(super) fn recovery(closed: bool, settled: bool) -> Recovered {
    if closed {
        Recovered::Excluded
    } else if settled {
        Recovered::Decided
    } else {
        Recovered::Open
    }
}
