//! Which statement a held read stopped, and when its failure calls for a new transaction.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Change {
    Begin,
    Stop { has_work: bool },
}

/// Beginning a statement clears its predecessor's stop.
/// A refusal only stops work that the watch still owns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    change is Begin ==> !out,
    change == (Change::Stop { has_work: false }) ==> out == previous,
    change == (Change::Stop { has_work: true }) ==> out,
))]
pub(super) fn is_stopped(previous: bool, change: Change) -> bool {
    match change {
        Change::Begin => false,
        Change::Stop { has_work } => previous || has_work,
    }
}

/// A renewed snapshot has no held stop to report.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held_stop == Some(true),
))]
pub(super) fn asks_anew(held_stop: Option<bool>) -> bool {
    match held_stop {
        Some(stopped) => stopped,
        None => false,
    }
}
