//! Inclusive cell bounds, open key ends and span coalescing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn open_end(length: usize) -> bool { length == 0 }

pub open spec fn retained(last: usize, next: usize, earlier: bool) -> bool {
    open_end(last) || (!open_end(next) && !earlier)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < end <= 0x1_0000_0000_0000_0000,
    ensures out as int == end - 1,
))]
pub(crate) fn last_cell(end: u128) -> u64 {
    (end - 1) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!open_end(length) && !beyond),
))]
pub(crate) fn inside_limit(length: usize, beyond: bool) -> bool {
    length != 0 && !beyond
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left_before { right } else { left },
))]
pub(crate) fn later<T>(left: T, right: T, left_before: bool) -> T {
    if left_before { right } else { left }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if right_before { right } else { left },
))]
pub(crate) fn earlier<T>(left: T, right: T, right_before: bool) -> T {
    if right_before { right } else { left }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained(last, next, earlier)),
))]
pub(crate) fn keep_end(last: usize, next: usize, earlier: bool) -> bool {
    last == 0 || (next != 0 && !earlier)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0,
    ensures out + 1 == count,
))]
pub(crate) fn predecessor(count: usize) -> usize {
    count - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match both { Some(joined) => joined, None => next },
))]
pub(crate) fn coalesced<T>(both: Option<T>, next: T) -> T {
    match both { Some(joined) => joined, None => next }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!key_before),
))]
pub(crate) fn started(key_before: bool) -> bool {
    !key_before
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (open_end(length)),
))]
pub(crate) fn unbounded(length: usize) -> bool {
    length == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 16 ==> #[trigger] out@[i] == fill,
))]
pub(crate) fn place_extreme(fill: u8) -> [u8; 16] {
    [fill; 16]
}
