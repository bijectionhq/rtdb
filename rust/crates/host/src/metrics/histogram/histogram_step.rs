//! Bins, ranks and window turns of a timer histogram.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The binary exponents that a histogram of `width` from `low` on tells apart.
pub open spec fn holds(low: int, width: int, exponent: int) -> bool {
    low <= exponent && exponent < low + width
}

/// Bin zero counts the zeros. Each exponent has sixteen bins after it.
pub open spec fn bin_of(exponent: int, minimum: int, sixteenth: int) -> int {
    1 + (exponent - minimum) * 16 + sixteenth
}

pub open spec fn exponent_of(minimum: int, index: int) -> int {
    minimum + (index - 1) / 16
}
}

/// The binary exponent of the values in the bin at `index`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= index <= 32_768, -2048 <= minimum <= 2048,
    ensures out as int == exponent_of(minimum as int, index as int),
))]
pub(super) fn exponent_at(minimum: i32, index: usize) -> i32 {
    minimum + ((index - 1) / 16) as i32
}

/// The sixteenths of the power of two at which the bin at `index` begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= index,
    ensures out as int == 16 + (index - 1) % 16, 16 <= out < 32,
))]
pub(super) fn mantissa(index: usize) -> usize {
    16 + (index - 1) % 16
}

/// The binary exponent that the bits of a positive double state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == ((bits >> 52u64) & 0x7ffu64) as int - 1023,
        -1023 <= out <= 1024,
))]
pub(super) fn raw_exponent(bits: u64) -> i32 {
    #[cfg(verus_keep_ghost)]
    proof! { assert(((bits >> 52u64) & 0x7ffu64) <= 0x7ffu64) by (bit_vector); }
    ((bits >> 52u64) & 0x7ffu64) as i32 - 1023
}

/// The first four bits after the leading one: the bin among the sixteen of its exponent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == ((bits >> 48u64) & 15u64) as int, out < 16,
))]
pub(super) fn sixteenth(bits: u64) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! { assert(((bits >> 48u64) & 15u64) <= 15u64) by (bit_vector); }
    ((bits >> 48u64) & 15u64) as usize
}

/// Whether `bins` counters from `minimum` on have a place for values of `exponent`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= bins <= 32_768, -2048 <= minimum <= 2048,
    ensures out <==> (minimum <= exponent && exponent < minimum + (bins - 1) / 16),
))]
pub(super) fn has_bins(exponent: i32, minimum: i32, bins: usize) -> bool {
    minimum <= exponent && exponent < minimum + ((bins - 1) / 16) as i32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires minimum <= exponent, exponent - minimum <= 4096, sixteenth < 16,
    ensures out as int == bin_of(exponent as int, minimum as int, sixteenth as int), out >= 1,
))]
pub(super) fn bin(exponent: i32, minimum: i32, sixteenth: usize) -> usize {
    1 + (exponent - minimum) as usize * 16 + sixteenth
}

/// How far one turn moves a range: no farther than it has to, and never so far that nothing of the range stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires distance >= 1, width >= 3,
    ensures
        1 <= out <= distance, out <= width - 2, out <= 50,
        out == distance || out == width - 2 || out == 50,
))]
pub(super) fn turn(distance: i32, width: i32) -> i32 {
    let kept = width - 2;
    let near = if distance <= kept { distance } else { kept };
    if near <= 50 { near } else { 50 }
}

/// Moves or widens the range of `width` exponents from `low` on until it holds `exponent`, while it still holds the
/// `minimum` and the `maximum` that are counted already. Answers whether 59 exponents are enough, the low end and the width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        -4096 <= low <= 4096, 3 <= width <= 59, -4096 <= exponent <= 4096,
        -4096 <= minimum <= 4096, -4096 <= maximum <= 4096,
    ensures
        3 <= out.2 <= 59,
        out.0 ==> holds(out.1 as int, out.2 as int, exponent as int),
        (out.0 && low <= minimum && maximum < low + width) ==> (out.1 <= minimum && maximum < out.1 + out.2),
))]
pub(super) fn cover(low: i32, width: i32, minimum: i32, maximum: i32, exponent: i32) -> (bool, i32, i32) {
    let mut at = low;
    let mut span = width;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            -4096 <= at <= 4096, 3 <= span <= 59, -4096 <= exponent <= 4096,
            -4096 <= minimum <= 4096, -4096 <= maximum <= 4096,
            (low <= minimum && maximum < low + width) ==> (at <= minimum && maximum < at + span),
        decreases at - exponent,
    ))]
    while exponent < at {
        let shift = turn(at - exponent, span);
        if maximum >= at - shift + span {
            if span + shift > 59 {
                return (false, at, span);
            }
            span += shift;
        }
        at -= shift;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            -4096 <= at <= exponent, 3 <= span <= 59, exponent <= 4096,
            -4096 <= minimum <= 4096, -4096 <= maximum <= 4096,
            (low <= minimum && maximum < low + width) ==> (at <= minimum && maximum < at + span),
        decreases exponent - at - span + 1,
    ))]
    while exponent >= at + span {
        let shift = turn(exponent - at - span + 1, span);
        if minimum >= at + shift {
            at += shift;
        } else {
            if span + shift > 59 {
                return (false, at, span);
            }
            span += shift;
        }
    }
    (true, at, span)
}

/// A percentile asks for one counted value at least.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, rank >= 1 ==> out == rank, rank < 1 ==> out == 1,
))]
pub(super) fn rank_floor(rank: i64) -> i64 {
    if rank < 1 { 1 } else { rank }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= index,
        held matches Some(held) ==> out <= held,
        out == index || held == Some(out),
))]
pub(super) fn lowest(held: Option<usize>, index: usize) -> usize {
    match held {
        Some(held) => if held < index { held } else { index },
        None => index,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= index, out >= held, out == index || out == held,
))]
pub(super) fn highest(held: usize, index: usize) -> usize {
    if held < index { index } else { held }
}

/// The windows that ended in `elapsed`, and `windows` where all of them did.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires period > 0, windows >= 0,
    ensures
        0 <= out <= windows,
        elapsed < period ==> out == 0,
        elapsed >= period ==> out as int == (if elapsed as int / period as int <= windows { elapsed as int / period as int } else { windows as int }),
))]
pub(super) fn rotations(elapsed: i64, period: i64, windows: i64) -> i64 {
    if elapsed < period {
        return 0;
    }
    let ended = elapsed as u64 / period as u64;
    if ended <= windows as u64 { ended as i64 } else { windows }
}

/// The start of the window that `now` falls into, `elapsed` after the start of an earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires elapsed >= 0, period > 0, i64::MIN + period <= now,
    ensures out as int == now as int - elapsed as int % period as int, now - period < out <= now,
))]
pub(super) fn window_start(now: i64, elapsed: i64, period: i64) -> i64 {
    now - (elapsed as u64 % period as u64) as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires current < windows,
    ensures
        out < windows,
        current + 1 < windows ==> out == current + 1,
        current + 1 == windows ==> out == 0,
))]
pub(super) fn next_window(current: usize, windows: usize) -> usize {
    if current + 1 < windows { current + 1 } else { 0 }
}

/// The nanoseconds of a duration in the range of the sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == (if nanos <= i64::MAX as u128 { nanos as int } else { i64::MAX as int }),
))]
pub(super) fn capped_nanos(nanos: u128) -> i64 {
    if nanos <= i64::MAX as u128 { nanos as i64 } else { i64::MAX }
}
