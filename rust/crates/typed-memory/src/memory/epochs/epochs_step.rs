//! Which part of a write moves an epoch, and at which cut an expectation is checked.
//!
//! `verification/verus/w27_c06_steps` mounts this file with `memory_step`, whose rule on erasure it feeds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the row that a removal leaves is a live binding. `None` stands for a table that holds no bindings.
pub open spec fn removed(system: bool) -> Option<bool> { if system { Some(false) } else { None } }

}

/// A removal leaves no live binding in a table of bindings, and says nothing of any other table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == removed(system)))]
pub(super) fn removed_row(system: bool) -> Option<bool> {
    if system { Some(false) } else { None }
}

/// The value that a put shows its partition: none where the row ends before it is valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if shows { value } else { None }))]
pub(super) fn shown_value<T>(value: Option<T>, shows: bool) -> Option<T> {
    if shows { value } else { None }
}

/// The version whose epochs answer: the one asked for, or else the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match asked { Some(version) => version, None => head },
))]
pub(super) fn checked_version(asked: Option<u64>, head: u64) -> u64 {
    match asked {
        Some(version) => version,
        None => head,
    }
}
