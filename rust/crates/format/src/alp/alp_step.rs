//! Which scale and encoding a page of floats gets, and which of its rows a scan reads.
//!
//! `verification/verus/w19_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The encoding that stores a page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Shortest { Decimal, Xor, Raw }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn least(one: int, other: int) -> int { if one <= other { one } else { other } }

/// `at` as a row of a page of `rows` rows that begins at `start`.
pub open spec fn in_page(at: int, start: int, rows: int) -> int {
    if at <= start { 0 } else { least(at - start, rows) }
}

/// The bytes of a page in one encoding.
pub open spec fn length_of(encoding: Shortest, decimal: usize, xor: usize, raw: usize) -> usize {
    match encoding { Shortest::Decimal => decimal, Shortest::Xor => xor, Shortest::Raw => raw }
}

pub open spec fn magnitude(value: int) -> int { if value < 0 { -value } else { value } }

}

/// How many values of a page a scale is tried on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least(rows as int, 16)))]
pub(super) fn sampled(rows: usize) -> usize {
    if rows <= 16 { rows } else { 16 }
}

/// The least and the greatest integer after one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <= low, out.0 <= value, out.0 == low || out.0 == value,
        out.1 >= high, out.1 >= value, out.1 == high || out.1 == value,
))]
pub(super) fn widened(low: i64, high: i64, value: i64) -> (i64, i64) {
    (if value < low { value } else { low }, if value > high { value } else { high })
}

/// Whether a scale is better than the best one so far. Fewer misses count before narrower codes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (misses < best_misses || (misses == best_misses && width < best_width)),
))]
pub(super) fn is_closer(misses: usize, width: u32, best_misses: usize, best_width: u32) -> bool {
    misses < best_misses || (misses == best_misses && width < best_width)
}

/// Whether no scale can be better than this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (misses > 0 || width > 0)))]
pub(super) fn is_perfect(misses: usize, width: u32) -> bool {
    misses == 0 && width == 0
}

/// The integer that stands for a value, where it reads back as the same bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if read == written { Some(integer) } else { None }))]
pub(super) fn exact_integer(integer: i64, read: u64, written: u64) -> Option<i64> {
    if read == written { Some(integer) } else { None }
}

/// The bytes of `rows` floats that are stored as they are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least(rows * 8, usize::MAX as int)))]
pub(super) fn raw_bytes(rows: usize) -> usize {
    if rows <= usize::MAX / 8 { rows * 8 } else { usize::MAX }
}

/// The shortest encoding of a page, by the bytes of each. A decimal page is read fastest and wins a tie.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        length_of(out, decimal, xor, raw) <= decimal,
        length_of(out, decimal, xor, raw) <= xor,
        length_of(out, decimal, xor, raw) <= raw,
        decimal <= xor && decimal <= raw ==> out is Decimal,
        out is Xor ==> xor < raw,
))]
pub(super) fn shortest(decimal: usize, xor: usize, raw: usize) -> Shortest {
    if decimal <= xor && decimal <= raw {
        Shortest::Decimal
    } else if xor < raw {
        Shortest::Xor
    } else {
        Shortest::Raw
    }
}

/// Whether a stream has the count that its block names, where the block names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (expected is Some && expected != Some(count))))]
pub(super) fn has_count(expected: Option<usize>, count: usize) -> bool {
    match expected {
        Some(expected) => expected == count,
        None => true,
    }
}

/// Whether a stream of `count` values holds the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> start <= end <= count))]
pub(super) fn holds_range(start: usize, end: usize, count: usize) -> bool {
    start <= end && end <= count
}

/// The rows of the page that begins at `start`, of `most` at most.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_page(count as int, start as int, most as int)))]
pub(super) fn rows_from(start: usize, count: usize, most: usize) -> usize {
    if count <= start {
        0
    } else if count - start <= most {
        count - start
    } else {
        most
    }
}

/// The rows of a page that a range reads. None where it reads no row of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> in_page(from as int, start as int, rows as int) == in_page(to as int, start as int, rows as int),
        out matches Some(part) ==> part.0 == in_page(from as int, start as int, rows as int)
            && part.1 == in_page(to as int, start as int, rows as int) && part.0 <= rows && part.1 <= rows,
))]
pub(super) fn page_part(from: usize, to: usize, start: usize, rows: usize) -> Option<(usize, usize)> {
    let low = rows_from(start, from, rows);
    let high = rows_from(start, to, rows);
    if low == high { None } else { Some((low, high)) }
}

/// How far the integers from `low` to `high` lie from zero at most.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= magnitude(low as int), out >= magnitude(high as int),
        out == magnitude(low as int) || out == magnitude(high as int),
))]
pub(super) fn farthest(low: i64, high: i64) -> i128 {
    let below = if low < 0 { -(low as i128) } else { low as i128 };
    let above = if high < 0 { -(high as i128) } else { high as i128 };
    if below >= above { below } else { above }
}

/// Whether every partial sum of a run is exact on the binary grid of its scale: the scale only divides, the sum before the
/// run lies on the grid, and neither it nor the run leaves the whole numbers that a float holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (factor == 0 && on_grid && held && bound <= 0x10_0000_0000_0000),
))]
pub(super) fn sums_exactly(factor: u8, on_grid: bool, held: bool, bound: i128) -> bool {
    factor == 0 && on_grid && held && bound <= 0x10_0000_0000_0000
}
