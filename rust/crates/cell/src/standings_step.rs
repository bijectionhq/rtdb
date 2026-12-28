//! How a refusal of the standing record is told in the words of the log.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fault {
    Damaged,
    Gone,
    Denied,
    /// The record admits no such edit.
    Decided,
    Passing,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause {
    /// The edit may be in force.
    Unknown,
    Damaged,
    Gone,
    Denied,
    Decided,
    Passing,
}

/// An edit whose write may have landed is never told as refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> doubted,
        !doubted ==> out == match fault {
            Fault::Damaged => Cause::Damaged,
            Fault::Gone => Cause::Gone,
            Fault::Denied => Cause::Denied,
            Fault::Decided => Cause::Decided,
            Fault::Passing => Cause::Passing,
        },
))]
pub(super) fn cause(doubted: bool, fault: Fault) -> Cause {
    if doubted { return Cause::Unknown; }
    match fault {
        Fault::Damaged => Cause::Damaged,
        Fault::Gone => Cause::Gone,
        Fault::Denied => Cause::Denied,
        Fault::Decided => Cause::Decided,
        Fault::Passing => Cause::Passing,
    }
}

/// Whether the record changed since the edit was decided.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held != decided_on))]
pub(super) fn moved_on(held: u64, decided_on: u64) -> bool {
    held != decided_on
}
