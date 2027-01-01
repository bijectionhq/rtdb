//! What a credit draws from its budget and gives back, and when a vector must grow first.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// How much of `whole` is left without `part`.
pub open spec fn less(whole: int, part: int) -> int {
    if part <= whole { whole - part } else { 0 }
}

/// Whether a credit that holds `slack` unused bytes gives some back.
pub open spec fn gives_back(slack: int, chunk: int) -> bool {
    slack >= chunk
}

pub open spec fn short(length: int, capacity: int, more: int) -> bool {
    length + more > capacity
}
}

/// The bytes in use once `bytes` more are. `None` past the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> (sum as int == in_use as int + bytes as int),
        out is None ==> (in_use as int + bytes as int > usize::MAX as int),
))]
pub(crate) fn used_with(in_use: usize, bytes: usize) -> Option<usize> {
    in_use.checked_add(bytes)
}

/// The slack that is left where it covers a charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes <= slack,
        out matches Some(left) ==> (left as int + bytes as int == slack as int),
))]
pub(crate) fn from_slack(slack: usize, bytes: usize) -> Option<usize> {
    if slack >= bytes { Some(slack - bytes) } else { None }
}

/// `whole` without `part`, and nothing where `part` is more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == less(whole as int, part as int),
))]
pub(crate) fn without(whole: usize, part: usize) -> usize {
    if whole >= part { whole - part } else { 0 }
}

/// What a refill asks of the budget: a chunk, or the shortfall where that is more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= shortfall, out >= chunk, out == shortfall || out == chunk,
))]
pub(crate) fn refill_size(shortfall: usize, chunk: usize) -> usize {
    if shortfall >= chunk { shortfall } else { chunk }
}

/// Whether a refused refill may be asked again for the shortfall alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> asked > shortfall,
))]
pub(crate) fn asks_less(asked: usize, shortfall: usize) -> bool {
    asked > shortfall
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires asked >= shortfall,
    ensures
        out is None <==> asked == shortfall,
        out matches Some(bytes) ==> bytes == shortfall && bytes < asked,
))]
pub(crate) fn retry_refill(asked: usize, shortfall: usize) -> Option<usize> {
    if asks_less(asked, shortfall) { Some(shortfall) } else { None }
}

/// The bytes that a release returns. It returns no more than are in use.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= bytes, out <= in_use, out == bytes || out == in_use,
))]
pub(crate) fn returned(bytes: usize, in_use: usize) -> usize {
    if bytes <= in_use { bytes } else { in_use }
}

/// `one` and `other` together. They stop at the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        one as int + other as int <= usize::MAX as int ==> out as int == one as int + other as int,
        one as int + other as int > usize::MAX as int ==> out == usize::MAX,
))]
pub(crate) fn together(one: usize, other: usize) -> usize {
    if one <= usize::MAX - other { one + other } else { usize::MAX }
}

/// Whether a release settles the reservation. A credit without chunks always does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> gives_back(slack as int, chunk as int),
))]
pub(crate) fn settles(slack: usize, chunk: usize) -> bool {
    slack >= chunk
}

/// The slack that a settled credit keeps, always less than one chunk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        chunk == 0 ==> out == 0,
        chunk > 0 ==> (out < chunk && out as int == (slack as int) % (chunk as int)),
))]
pub(crate) fn kept_slack(slack: usize, chunk: usize) -> usize {
    if chunk == 0 { 0 } else { slack % chunk }
}

/// Whether an allocation of this size is charged. One without bytes takes no memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> size == 0,
))]
pub(crate) fn is_charged(size: usize) -> bool {
    size > 0
}

/// Whether `more` elements do not fit in the rest of a vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> short(length as int, capacity as int, more as int),
))]
pub(crate) fn lacks_room(length: usize, capacity: usize, more: usize) -> bool {
    length > capacity || capacity - length < more
}

/// How many elements to reserve before a vector is resized. `None` where it already has the room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (length < resized && capacity < resized),
        out matches Some(more) ==> (length as int + more as int == resized as int),
))]
pub(crate) fn resize_room(length: usize, capacity: usize, resized: usize) -> Option<usize> {
    if length < resized && capacity < resized { Some(resized - length) } else { None }
}

/// Growth keeps the old allocation charged and funds only the increase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        new_size <= old_size ==> out == 0,
        old_size < new_size ==> old_size as int + out as int == new_size as int,
))]
pub(crate) fn growth_charge(old_size: usize, new_size: usize) -> usize {
    without(new_size, old_size)
}

/// A failed allocation returns exactly the charge admitted for this attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> failed,
        out matches Some(bytes) ==> bytes == additional,
))]
pub(crate) fn allocation_refund(additional: usize, failed: bool) -> Option<usize> {
    if failed { Some(additional) } else { None }
}

/// Bytes surrendered after a successful shrink or a deallocation that retains no bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        retained == 0 ==> out == old_size,
        retained <= old_size ==> out as int + retained as int == old_size as int,
        retained > old_size ==> out == 0,
))]
pub(crate) fn released_charge(old_size: usize, retained: usize) -> usize {
    without(old_size, retained)
}
