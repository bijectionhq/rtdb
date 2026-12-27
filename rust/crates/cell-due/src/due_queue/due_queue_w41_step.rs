//! Where an item stands once an arm met it.
//!
//! `verification/verus/w41_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The times of an item: the one that it is indexed at, the one that it was armed for, and the wait that its time was set for.
#[derive(Clone, Copy)]
pub(super) struct Slot {
    pub at: i64,
    pub deadline: i64,
    pub waits: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An arm that brings an item forward gives it its own time and wait. The item keeps the earlier deadline of the two.
pub(super) open spec fn turned(forward: bool, held: Slot, at: i64, waits: Option<i64>) -> Slot {
    if forward {
        Slot { at, deadline: if held.deadline <= at { held.deadline } else { at }, waits }
    } else {
        held
    }
}

}

/// The times of an item after an arm for `at` with the wait `waits`. An arm that only renews the item moves none of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turned(forward, held, at, waits)))]
pub(super) fn rescheduled(forward: bool, held: Slot, at: i64, waits: Option<i64>) -> Slot {
    if !forward {
        return held;
    }
    let deadline = if at < held.deadline { at } else { held.deadline };
    Slot { at, deadline, waits }
}
