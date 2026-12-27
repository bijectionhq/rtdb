//! Queue order and the weight charged to each queue by the blob lane.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Queue {
    Foreground,
    Replay,
    Background,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn rank(queue: Queue) -> usize {
    if queue is Foreground { 0 } else if queue is Replay { 1 } else { 2 }
}

pub(super) open spec fn weight(index: usize) -> u128 {
    if index == 0 { 8 } else if index == 1 { 4 } else { 1 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rank(queue), out < 3,
))]
pub(super) const fn priority_index(queue: Queue) -> usize {
    match queue {
        Queue::Foreground => 0,
        Queue::Replay => 1,
        Queue::Background => 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 3,
    ensures out == weight(index), out > 0,
))]
pub(super) fn service_weight(index: usize) -> u128 {
    [8u128, 4, 1][index]
}
