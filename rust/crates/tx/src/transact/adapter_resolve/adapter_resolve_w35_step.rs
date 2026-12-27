//! How long a receipt answers a retry, and which miss a round of reads gives back.
//!
//! `verification/verus/w35_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which of the three bounds is the retention of a receipt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retention {
    Configured,
    /// The default, which is also the most.
    Standard,
    /// The history window of the database.
    Window,
}

/// What a failed read does to the round that it is part of.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Miss {
    /// The round goes on, and refuses with this error unless a later one takes its place.
    Kept,
    /// The round goes on, and refuses with the error that it has.
    Passed,
    /// The round ends here.
    Ends,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bound that `by` names.
pub(super) open spec fn bound(by: Retention, configured: u128, standard: u128, window: u128) -> u128 {
    match by {
        Retention::Configured => configured,
        Retention::Standard => standard,
        Retention::Window => window,
    }
}

/// A read of the write itself takes the place of any miss, and an unknown erase only an empty one.
pub(super) open spec fn miss_of(needs_reads: bool, erases_unknown: bool, held: bool) -> Miss {
    if needs_reads || (erases_unknown && !held) {
        Miss::Kept
    } else if erases_unknown {
        Miss::Passed
    } else {
        Miss::Ends
    }
}

}

/// The shortest of the three bounds, each in nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bound(out, configured, standard, window) <= configured,
    bound(out, configured, standard, window) <= standard,
    bound(out, configured, standard, window) <= window,
))]
pub(super) fn shortest(configured: u128, standard: u128, window: u128) -> Retention {
    if configured <= standard && configured <= window {
        Retention::Configured
    } else if standard <= window {
        Retention::Standard
    } else {
        Retention::Window
    }
}

/// `held` says that the round has a miss already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == miss_of(needs_reads, erases_unknown, held)))]
pub(super) fn missed(needs_reads: bool, erases_unknown: bool, held: bool) -> Miss {
    if needs_reads {
        Miss::Kept
    } else if !erases_unknown {
        Miss::Ends
    } else if held {
        Miss::Passed
    } else {
        Miss::Kept
    }
}
