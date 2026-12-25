//! Whether a lost database still has a reader besides the one that succeeded it.
//!
//! A fork that was taken before the loss reads the erases of the successor. No other one follows: a fork opens its edge on the lost
//! database and then judges it again, and a lost end refuses it. Verus area `erase_relatives`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `children` and `editing` are what the register of the lost database counts, `linked` whether the successor is one of those
/// children, and `edges` whether an edge stands that is not the successor's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == !(children <= (if linked { 1int } else { 0int }) && !editing && !edges),
))]
pub(super) fn has_other_reader(children: u64, linked: bool, editing: bool, edges: bool) -> bool {
    children > (if linked { 1 } else { 0 }) || editing || edges
}
