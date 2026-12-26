//! Where a decided submission stands on its log, and what is left of one that writes nothing.
//!
//! `verification/verus/w29_c19_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn follows(last: Option<i64>, time: i64) -> bool {
    last is None || last->Some_0 < time
}

pub open spec fn residual(applied: bool, stamps: bool, cover: Option<u64>) -> Option<u64> {
    if applied && !stamps { cover } else { None }
}

}

/// The custody position that an applied decision leaves to its host when it stamps no state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == residual(applied, stamps, cover)))]
pub(super) fn residual_cover(applied: bool, stamps: bool, cover: Option<u64>) -> Option<u64> {
    if applied && !stamps { cover } else { None }
}

/// Whether the time of a decision does not come after the last time of its log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !follows(last, time)))]
pub(super) fn is_not_later(time: i64, last: Option<i64>) -> bool {
    match last {
        Some(last) => time <= last,
        None => false,
    }
}

/// Whether a decision takes a position or a time that its log has passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through <= head || !follows(last, time))))]
pub(super) fn is_behind(through: u64, head: u64, time: i64, last: Option<i64>) -> bool {
    through <= head || is_not_later(time, last)
}
