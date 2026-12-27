//! When an operator is told of a served log that does not come back, and of which break.
//!
//! `verification/verus/w24_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The operator was told of the break `number`, and not only of an earlier one.
pub open spec fn knows(seen: Option<(u64, bool)>, number: u64) -> bool { seen == Some((number, true)) }

pub open spec fn owes(lasted: u128, after: u128, told: bool) -> bool { lasted >= after && !told }

pub open spec fn telling<T>(told: bool, number: u64, lasted: T) -> Option<(u64, T)> {
    if told { Some((number, lasted)) } else { None }
}

}

/// Whether the break that stands is the one seen before. Another one starts a new count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seen == number))]
pub(crate) fn same_break(seen: u64, number: u64) -> bool { seen == number }

/// Whether an operator was told of the break `number`. `seen` is the break last seen and whether it was told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> knows(seen, number)))]
pub(crate) fn was_told(seen: Option<(u64, bool)>, number: u64) -> bool {
    match seen {
        Some((seen, told)) => same_break(seen, number) && told,
        None => false,
    }
}

/// Whether a break has lasted longer than a takeover of the log or a restart of a keeper takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lasted >= after))]
pub(crate) fn lasts(lasted: u128, after: u128) -> bool { lasted >= after }

/// Whether an operator is told now: once for a break, and not before it has lasted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owes(lasted, after, told)))]
pub(crate) fn owes_word(lasted: u128, after: u128, told: bool) -> bool { lasts(lasted, after) && !told }

/// What the node says of its break to the rule that ends it. It says nothing before an operator was told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == telling(told, number, lasted)))]
pub(crate) fn break_told<T>(told: bool, number: u64, lasted: T) -> Option<(u64, T)> {
    if told { Some((number, lasted)) } else { None }
}

/// What the gauge shows: how long the break lasts, and `none` where none stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    standing matches Some(lasted) ==> out == lasted,
    standing is None ==> out == none,
))]
pub(crate) fn shown<T>(standing: Option<T>, none: T) -> T {
    match standing {
        Some(lasted) => lasted,
        None => none,
    }
}

/// The memory that one reading of the gauge reserves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1024))]
pub(crate) fn gauge_bytes() -> usize { 1024 }
