#![allow(unexpected_cfgs)]
//! Whether one configured grant admits all the rights that a request needs.
//!
//! The rights of a request are admitted together or not at all, and a request that names no right is refused.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a configured grant answers to a request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Grant {
    /// It holds every right that the request needs.
    Whole,
    /// It may read and may not write, and the request needs Write. The refusal says so.
    ReadOnly,
    /// The refusal tells nothing of the rights that it holds.
    Refused,
}

/// The rights whose lack a refusal may tell, as bits.
#[derive(Clone, Copy)]
pub(super) struct Told {
    pub(super) read: u16,
    pub(super) write: u16,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn holds(held: u16, needed: u16) -> bool { held & needed == needed }

pub(super) open spec fn granted(held: u16, needed: u16, told: Told) -> Grant {
    if needed != 0 && holds(held, needed) {
        Grant::Whole
    } else if holds(needed, told.write) && !holds(held, told.write) && holds(held, told.read) {
        Grant::ReadOnly
    } else {
        Grant::Refused
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == granted(held, needed, told)))]
pub(super) fn grant(held: u16, needed: u16, told: Told) -> Grant {
    if needed != 0 && held & needed == needed {
        Grant::Whole
    } else if needed & told.write == told.write && held & told.write != told.write && held & told.read == told.read {
        Grant::ReadOnly
    } else {
        Grant::Refused
    }
}
