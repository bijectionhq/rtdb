//! What the fields of a Flight SQL ticket are charged as, and which decimal and time headers are stated.
//!
//! A charge that a `usize` cannot hold is `None`, and never a smaller one.
//! `verification/verus/w28_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn allocation(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

/// The charge of a text: every byte may be escaped.
pub open spec fn escaped(length: int) -> int { length * 2 + 16 }

/// The sum of the first `count` parts.
pub open spec fn sum_of(parts: Seq<usize>, count: int) -> int
    decreases count,
{
    if count <= 0 { 0 } else { sum_of(parts, count - 1) + parts[count - 1] }
}

/// More parts never add up to less.
pub proof fn sums_grow(parts: Seq<usize>, some: int, more: int)
    requires 0 <= some <= more <= parts.len(),
    ensures 0 <= sum_of(parts, some) <= sum_of(parts, more),
    decreases more,
{
    reveal_with_fuel(sum_of, 2);
    if some < more {
        sums_grow(parts, some, more - 1);
    } else if some > 0 {
        sums_grow(parts, some - 1, more - 1);
    }
}

}

/// `bytes` and one more text of `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == allocation(bytes + escaped(length as int))))]
pub(crate) fn with_text(bytes: usize, length: usize) -> Option<usize> {
    match length.checked_mul(2) {
        Some(doubled) => match doubled.checked_add(16) {
            Some(text) => bytes.checked_add(text),
            None => None,
        },
        None => None,
    }
}

/// One text of `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == allocation(escaped(length as int))))]
pub(crate) fn text(length: usize) -> Option<usize> {
    with_text(0, length)
}

/// `bytes` and the visible time of one more database, whose name has `name` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == allocation(bytes + name + 32)))]
pub(crate) fn with_visible(bytes: usize, name: usize) -> Option<usize> {
    match name.checked_add(32) {
        Some(entry) => bytes.checked_add(entry),
        None => None,
    }
}

/// The partition of a run, whose value takes `size` bytes in memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == allocation(if present { size + 32 } else { 0 }),
))]
pub(crate) fn partition(present: bool, size: usize) -> Option<usize> {
    if present { size.checked_add(32) } else { Some(0) }
}

/// All parts of a ticket together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == allocation(sum_of(parts@, parts@.len() as int))))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn total(parts: &[usize]) -> Option<usize> {
    let mut bytes = 0usize;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= parts.len(),
            bytes == sum_of(parts@, i as int),
        decreases parts.len() - i,
    ))]
    while i < parts.len() {
        #[cfg(verus_keep_ghost)]
        proof! { sums_grow(parts@, i as int + 1, parts@.len() as int); }
        match bytes.checked_add(parts[i]) {
            Some(more) => bytes = more,
            None => return None,
        }
        i += 1;
    }
    Some(bytes)
}

/// The fields of a ticket with what frames them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == allocation(body + 256)))]
pub(crate) fn framed(body: usize) -> Option<usize> {
    body.checked_add(256)
}

/// Whether a header is a decimal number once its sign is taken off.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (digits > 0 && all_decimal)))]
pub(crate) fn is_decimal(digits: usize, all_decimal: bool) -> bool {
    digits != 0 && all_decimal
}

/// Whether the headers state a range of valid time. One end is enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!from && !to)))]
pub(crate) fn states_range(from: bool, to: bool) -> bool {
    from || to
}

/// The range of valid time that the headers state. An end that no header gives reaches as far as time does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    from is None && to is None ==> out is None,
    from is Some || to is Some ==> out is Some,
    out matches Some(range) ==> range.0 == (match from { Some(start) => start, None => earliest }),
    out matches Some(range) ==> range.1 == (match to { Some(end) => end, None => latest }),
))]
pub(crate) fn stated_range<T>(from: Option<T>, to: Option<T>, earliest: T, latest: T) -> Option<(T, T)> {
    if !states_range(from.is_some(), to.is_some()) {
        return None;
    }
    let start = match from {
        Some(start) => start,
        None => earliest,
    };
    let end = match to {
        Some(end) => end,
        None => latest,
    };
    Some((start, end))
}
