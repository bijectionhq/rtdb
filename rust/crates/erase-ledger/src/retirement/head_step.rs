//! What the head of the retirement journal says of one erase, and when the head may move.
//!
//! Entries retire in the order of their positions, with consecutive numbers (`window::following`). So every erase at or below the
//! head is retired, and the head needs no record of it. The head only moves up, so a retired erase stays retired.
//!
//! Verus area `erase_relatives`.
#![allow(unexpected_cfgs)]

use rtdb_value::algebra::join;
use super::record::{Retirement, through};
#[cfg(verus_keep_ghost)]
use {super::record::frontier_of, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn is_retired(head: Option<Retirement>, position: u64) -> bool {
    frontier_of(head) matches Some(through) && position <= through
}

}

/// Whether the erase at `position` is retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_retired(head, position)))]
pub(crate) fn reached(head: Option<Retirement>, position: u64) -> bool {
    join::reaches(through(head), Some(position))
}

/// Whether the head may move from what `observed` says to `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !is_retired(observed, next.through)))]
pub(crate) fn advances(observed: Option<Retirement>, next: Retirement) -> bool {
    !reached(observed, next.through)
}
