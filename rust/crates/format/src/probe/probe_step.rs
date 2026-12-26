//! The positions that a probe order starts from.
//!
//! `verification/verus/w27_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Each position stands at itself.
pub open spec fn numbered(order: Seq<usize>) -> bool {
    forall|at: int| 0 <= at < order.len() ==> #[trigger] order[at] == at
}

}

/// Every position below `count`, once and in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@.len() == count, numbered(out@)))]
pub(super) fn positions(count: usize) -> Vec<usize> {
    let mut order = Vec::with_capacity(count);
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= count,
            order@.len() == next,
            numbered(order@),
        decreases count - next,
    ))]
    while next < count {
        order.push(next);
        next += 1;
    }
    order
}
