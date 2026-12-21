#![allow(unexpected_cfgs)]

//! Reservation distance is the same in physical and logical coordinates.
//! The caller maps the head and the selected successor on the same line.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (head < u64::MAX && head + through < current + u64::MAX),
        out matches Some((decided, next)) ==> {
            &&& decided == if through > current { through } else { current }
            &&& next + current == head + decided + 1
            &&& head < next
        },
))]
pub(super) fn after(head: u64, current: u64, through: u64) -> Option<(u64, u64)> {
    let decided = through.max(current);
    let next = head.checked_add(decided - current)?.checked_add(1)?;
    Some((decided, next))
}
