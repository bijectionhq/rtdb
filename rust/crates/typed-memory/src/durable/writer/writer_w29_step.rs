//! What a turn of the single writer checks about its own record, its log and the erases that it still owes.
//!
//! `verification/verus/w29_c19_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn owes_replacement(newest: Option<u64>, replaced: u64, settles: bool) -> bool {
    settles || (newest is Some && newest->Some_0 > replaced)
}

}

/// Whether a record is of the head that was answered, and that head is one of the log that stands now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_head && covered)))]
pub(super) fn recorded_at_head(same_head: bool, covered: bool) -> bool {
    same_head && covered
}

/// Whether an applied batch closed any unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> erasures != 0))]
pub(super) fn erases_payload(erasures: usize) -> bool {
    erasures > 0
}

/// Whether the entry of a turn is the last one of a log that still takes entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (logged == expected && !stopped)))]
pub(super) fn took_sequence(logged: u64, expected: u64, stopped: bool) -> bool {
    logged == expected && !stopped
}

/// Whether a publication barrier comes inside a turn, or names an erase that was not captured.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(idle && !uncaptured)))]
pub(super) fn is_outside_barrier(idle: bool, uncaptured: bool) -> bool {
    !idle || uncaptured
}

/// Whether the checkpoint is owed again: an erase came after the last one, or one that it still owes can settle.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owes_replacement(newest, replaced, settles)))]
pub(super) fn owes_checkpoint(newest: Option<u64>, replaced: u64, settles: bool) -> bool {
    match newest {
        Some(at) => at > replaced || settles,
        None => settles,
    }
}
