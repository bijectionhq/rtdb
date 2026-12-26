//! Serving publication layout, partition maxima and nanosecond time caps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded(origin: Seq<u8>, attempt: Seq<u8>, i: int) -> u8 {
    if i < 32 { origin[i] } else { attempt[i - 32] }
}

pub open spec fn latest(left: i64, right: i64) -> i64 {
    if left < right { right } else { left }
}

pub open spec fn within(time: (i64, u32), upper: (i64, u32)) -> bool {
    time.0 < upper.0 || (time.0 == upper.0 && time.1 <= upper.1)
}

pub open spec fn capped<T>(time: Option<(T, (i64, u32))>, upper: (T, (i64, u32))) -> T {
    match time {
        None => upper.0,
        Some(t) => if within(t.1, upper.1) { t.0 } else { upper.0 },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> index < 32,
))]
pub(crate) fn in_origin(index: usize) -> bool {
    index < 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 48,
    ensures out == encoded(origin@, attempt@, index as int),
))]
pub(crate) fn prefix_byte(origin: &[u8; 32], attempt: &[u8; 16], index: usize) -> u8 {
    if in_origin(index) { origin[index] } else { attempt[index - 32] }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 48 ==> #[trigger] out@[i] == encoded(origin@, attempt@, i),
))]
pub(crate) fn prefix(origin: &[u8; 32], attempt: &[u8; 16]) -> [u8; 48] {
    let mut bytes = [0u8; 48];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 48,
            forall|j: int| 0 <= j < i ==> #[trigger] bytes@[j] == encoded(origin@, attempt@, j),
        decreases 48 - i,
    ))]
    while i < 48 {
        bytes[i] = prefix_byte(origin, attempt, i);
        i += 1;
    }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == right,
))]
pub(crate) fn same_width(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == latest(left, right),
))]
pub(crate) fn later_tx(left: i64, right: i64) -> i64 {
    if left >= right { left } else { right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> within(time, upper),
))]
pub(crate) fn at_or_before(time: (i64, u32), upper: (i64, u32)) -> bool {
    if time.0 == upper.0 { time.1 <= upper.1 } else { time.0 < upper.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(Some(time), upper),
))]
pub(crate) fn earlier<T>(time: (T, (i64, u32)), upper: (T, (i64, u32))) -> T {
    if at_or_before(time.1, upper.1) { time.0 } else { upper.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(time, upper),
))]
pub(crate) fn cap<T>(time: Option<(T, (i64, u32))>, upper: (T, (i64, u32))) -> T {
    match time { Some(t) => earlier(t, upper), None => upper.0 }
}
