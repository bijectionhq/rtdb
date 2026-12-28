//! The codes of one series page, and the values that they give back.
//!
//! A page of timestamps stores its first row, the step to its second one, and for each later row how its step differs from
//! the step before. [`code_rows`] makes them and [`rows_of`] gives the same rows back, also over a jump between the ends of
//! `i64`, because a step is taken modulo 2^64. A page of decimals stores each integer as its distance [`above`] the least
//! one, and [`raised`] gives it back; [`exceptions_of`] lists the rows that no integer stands for, and [`apart_of`] reads
//! the list. [`width_of`] is a width that holds every code, so packing loses no bit.
//! `verification/verus/page_codes` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::narrow;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::{axiom_u64_leading_zeros, u64_leading_zeros}};

/// The most rows of a page.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ROWS: usize = 128;

#[cfg(verus_keep_ghost)]
verus! {

/// `n` brought back into `i64` by at most one turn.
pub open spec fn wrapped(n: int) -> i64 {
    if n > i64::MAX {
        (n - 0x1_0000_0000_0000_0000) as i64
    } else if n < i64::MIN {
        (n + 0x1_0000_0000_0000_0000) as i64
    } else {
        n as i64
    }
}

/// The step from the row before `at` to the row at `at`.
pub open spec fn gap(rows: Seq<i64>, at: int) -> i64 { wrapped(rows[at] - rows[at - 1]) }

/// `delta` and `codes` are those of `rows`.
pub open spec fn coded(rows: Seq<i64>, delta: i64, codes: Seq<u64>) -> bool {
    &&& rows.len() >= 2 ==> gap(rows, 1) == delta
    &&& forall|k: int| 0 <= k < rows.len() - 2 ==>
        gap(rows, k + 2) == wrapped(gap(rows, k + 1) + varint::decoded_signed(#[trigger] codes[k]))
}

proof fn one_row_follows(before: i64, a: i64, b: i64)
    requires wrapped(a - before) == wrapped(b - before),
    ensures a == b,
{}

/// Two pages with the same first row, step and codes have the same rows.
pub(crate) proof fn a_page_has_one_reading(a: Seq<i64>, b: Seq<i64>, delta: i64, codes: Seq<u64>, at: int)
    requires a.len() == b.len(), 0 <= at < a.len(), a[0] == b[0], coded(a, delta, codes), coded(b, delta, codes),
    ensures a[at] == b[at], at >= 1 ==> gap(a, at) == gap(b, at),
    decreases at,
{
    if at >= 1 {
        a_page_has_one_reading(a, b, delta, codes, at - 1);
        if at >= 2 {
            let k = at - 2;
            assert(gap(a, k + 2) == wrapped(gap(a, k + 1) + varint::decoded_signed(codes[k])));
            assert(gap(b, k + 2) == wrapped(gap(b, k + 1) + varint::decoded_signed(codes[k])));
            assert(gap(a, k + 2) == gap(b, k + 2));
        }
        one_row_follows(a[at - 1], a[at], b[at]);
    }
}

/// The rows of `listed` ascend, and each is one of the first `count`.
pub open spec fn listable(listed: Seq<(usize, u64)>, count: int) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < listed.len() ==> (#[trigger] listed[i]).0 < (#[trigger] listed[j]).0
    &&& forall|i: int| 0 <= i < listed.len() ==> (#[trigger] listed[i]).0 < count
}

pub open spec fn names(listed: Seq<(usize, u64)>, row: int) -> bool {
    exists|i: int| 0 <= i < listed.len() && (#[trigger] listed[i]).0 == row
}

/// `listed` names each row that `apart` holds bits for, with these bits, and no other row.
pub open spec fn lists(listed: Seq<(usize, u64)>, apart: Seq<Option<u64>>, count: int) -> bool {
    &&& listable(listed, count)
    &&& forall|i: int| 0 <= i < listed.len() ==> apart[(#[trigger] listed[i]).0 as int] == Some(listed[i].1)
    &&& forall|row: int| 0 <= row < apart.len() && (#[trigger] apart[row]) is Some ==> names(listed, row)
}

proof fn a_difference_leads_there(from: i64, to: i64)
    ensures wrapped(from + wrapped(to - from)) == to,
{}

proof fn a_step_is_the_difference(from: i64, step: i64)
    ensures wrapped(wrapped(from + step) - from) == step,
{}

}

/// The least width that holds every code up to `high`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 64, forall|code: u64| code <= high ==> #[trigger] narrow(code, out as int),
))]
pub(crate) fn width_of(high: u64) -> u8 {
    #[cfg(verus_keep_ghost)]
    proof! { axiom_u64_leading_zeros(high); }
    let width = 64 - high.leading_zeros();
    #[cfg(verus_keep_ghost)]
    proof! {
        let bits = width as u64;
        assert(bits == sub(64, u64_leading_zeros(high) as u64));
        assert forall|code: u64| code <= high implies #[trigger] narrow(code, width as int) by {
            if bits < 64 {
                assert(code >> bits == 0) by (bit_vector) requires code <= high, high >> bits == 0, bits < 64;
            }
        }
    }
    width as u8
}

/// The step to the second row of `rows`, the code of each row after it, and a width that holds them. Codes past the last
/// row are zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rows@.len() <= 128,
    ensures
        coded(rows@, out.0, out.1@),
        rows@.len() < 2 ==> out.0 == 0,
        rows@.len() <= 2 ==> out.2 == 0,
        out.2 <= 64,
        forall|k: int| 0 <= k < 128 ==> narrow(#[trigger] out.1@[k], out.2 as int),
))]
pub(crate) fn code_rows(rows: &[i64]) -> (i64, [u64; ROWS], u8) {
    let mut codes = [0u64; ROWS];
    #[cfg(verus_keep_ghost)]
    proof! { assert((0u64 >> 0u64) == 0u64) by (bit_vector); }
    if rows.len() < 2 { return (0, codes, 0); }
    let delta = rows[1].wrapping_sub(rows[0]);
    if rows.len() == 2 { return (delta, codes, 0); }
    let mut before = delta;
    let mut high = 0u64;
    let mut at = 2usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            2 <= at <= rows@.len() <= 128, rows@.len() > 2,
            gap(rows@, 1) == delta, gap(rows@, at - 1) == before,
            forall|k: int| 0 <= k < at - 2 ==>
                gap(rows@, k + 2) == wrapped(gap(rows@, k + 1) + varint::decoded_signed(#[trigger] codes@[k])),
            forall|k: int| 0 <= k < 128 ==> #[trigger] codes@[k] <= high,
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let step = rows[at].wrapping_sub(rows[at - 1]);
        let code = varint::zigzag(step.wrapping_sub(before));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(gap(rows@, at as int) == step);
            a_difference_leads_there(before, step);
        }
        codes[at - 2] = code;
        if code > high { high = code; }
        before = step;
        at += 1;
    }
    (delta, codes, width_of(high))
}

/// The `count` rows of the page that starts at `first`. What stands after them is no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= 128,
    ensures out@[0] == first, coded(out@.take(count as int), delta, codes@),
))]
pub(crate) fn rows_of(first: i64, delta: i64, codes: &[u64; ROWS], count: usize) -> [i64; ROWS] {
    let mut rows = [0i64; ROWS];
    rows[0] = first;
    if count < 2 { return rows; }
    rows[1] = first.wrapping_add(delta);
    #[cfg(verus_keep_ghost)]
    proof! { a_step_is_the_difference(first, delta); }
    let mut step = delta;
    let mut at = 2usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            2 <= at <= count <= 128,
            rows@[0] == first, gap(rows@, 1) == delta, gap(rows@, at - 1) == step,
            forall|k: int| 0 <= k < at - 2 ==>
                gap(rows@, k + 2) == wrapped(gap(rows@, k + 1) + varint::decoded_signed(#[trigger] codes@[k])),
        decreases count - at,
    ))]
    while at < count {
        step = step.wrapping_add(varint::unzigzag(codes[at - 2]));
        let row = rows[at - 1].wrapping_add(step);
        #[cfg(verus_keep_ghost)]
        proof! { a_step_is_the_difference(rows@[at - 1], step); }
        rows[at] = row;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let page = rows@.take(count as int);
        assert(gap(page, 1) == gap(rows@, 1));
        assert forall|k: int| 0 <= k < page.len() - 2 implies
            gap(page, k + 2) == wrapped(gap(page, k + 1) + varint::decoded_signed(#[trigger] codes@[k])) by {
            assert(gap(page, k + 2) == gap(rows@, k + 2));
            assert(gap(page, k + 1) == gap(rows@, k + 1));
        }
    }
    rows
}

/// How far `value` lies above `low`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires low <= value, ensures low + out == value))]
pub(crate) fn above(low: i64, value: i64) -> u64 { (value as i128 - low as i128) as u64 }

/// The value that lies `code` above `low`. `None` where that is no `i64`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if low + code <= i64::MAX { Some((low + code) as i64) } else { None::<i64> }),
))]
pub(crate) fn raised(low: i64, code: u64) -> Option<i64> {
    let value = low as i128 + code as i128;
    if value > i64::MAX as i128 { return None; }
    Some(value as i64)
}

/// The rows that a decimal page stores apart from its frame, in their order, each with its bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= 128, forall|row: int| count <= row < 128 ==> (#[trigger] apart@[row]) is None,
    ensures lists(out@, apart@, count as int),
))]
pub(crate) fn exceptions_of(apart: &[Option<u64>; ROWS], count: usize) -> Vec<(usize, u64)> {
    let mut listed: Vec<(usize, u64)> = Vec::new();
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= count <= 128,
            listable(listed@, row as int),
            forall|i: int| 0 <= i < listed@.len() ==> apart@[(#[trigger] listed@[i]).0 as int] == Some(listed@[i].1),
            forall|at: int| 0 <= at < row && (#[trigger] apart@[at]) is Some ==> names(listed@, at),
        decreases count - row,
    ))]
    while row < count {
        if let Some(bits) = apart[row] {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = listed@; }
            listed.push((row, bits));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|at: int| 0 <= at <= row && (#[trigger] apart@[at]) is Some implies names(listed@, at) by {
                    if at == row {
                        assert(listed@[before.len() as int].0 == at);
                    } else {
                        let i = choose|i: int| 0 <= i < before.len() && (#[trigger] before[i]).0 == at;
                        assert(listed@[i].0 == at);
                    }
                }
            }
        }
        row += 1;
    }
    listed
}

/// The bits of each row that `listed` names. `None` where its rows do not ascend, or one is not of the first `count`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= 128,
    ensures
        out is Some <==> listable(listed@, count as int),
        out matches Some(apart) ==> lists(listed@, apart@, count as int),
))]
pub(crate) fn apart_of(listed: &[(usize, u64)], count: usize) -> Option<[Option<u64>; ROWS]> {
    let mut apart = [None::<u64>; ROWS];
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= listed@.len(),
            count <= 128,
            listable(listed@.take(i as int), count as int),
            forall|j: int| 0 <= j < i ==> apart@[(#[trigger] listed@[j]).0 as int] == Some(listed@[j].1),
            forall|row: int| 0 <= row < 128 && (#[trigger] apart@[row]) is Some ==> names(listed@.take(i as int), row),
        decreases listed@.len() - i,
    ))]
    while i < listed.len() {
        let (row, bits) = listed[i];
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = listed@.take(i as int);
            let ghost after = listed@.take(i + 1);
        }
        if row >= count || (i > 0 && listed[i - 1].0 >= row) { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|j: int| 0 <= j < i implies (#[trigger] listed@[j]).0 < row by {
                assert(before[j] == listed@[j] && before[i - 1] == listed@[i - 1]);
            }
            assert(after =~= before.push((row, bits)));
        }
        apart[row] = Some(bits);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < 128 && (#[trigger] apart@[at]) is Some implies names(after, at) by {
                if at == row {
                    assert(after[i as int].0 == at);
                } else {
                    let j = choose|j: int| 0 <= j < before.len() && (#[trigger] before[j]).0 == at;
                    assert(after[j].0 == at);
                }
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(listed@.take(i as int) =~= listed@); }
    Some(apart)
}

/// The end of the run of rows from `from` that no row stored apart breaks, at most `to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= to <= 128,
    ensures
        from <= out <= to,
        forall|row: int| from <= row < out ==> (#[trigger] apart@[row]) is None,
        out < to ==> apart@[out as int] is Some,
))]
pub(crate) fn run_end(apart: &[Option<u64>; ROWS], from: usize, to: usize) -> usize {
    let mut row = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= row <= to <= 128,
            forall|at: int| from <= at < row ==> (#[trigger] apart@[at]) is None,
        decreases to - row,
    ))]
    while row < to {
        if apart[row].is_some() { return row; }
        row += 1;
    }
    row
}

#[cfg(test)]
mod tests {
    use super::{ROWS, above, apart_of, code_rows, exceptions_of, raised, rows_of, run_end, width_of};

    #[test]
    fn a_run_ends_at_the_next_row_stored_apart() {
        let mut apart = [None; ROWS];
        for row in [3, 4, 127] { apart[row] = Some(0); }
        let ends = [(0, ROWS), (0, 2), (3, ROWS), (5, ROWS), (5, 127), (9, 9)].map(|(from, to)| run_end(&apart, from, to));
        assert_eq!(ends, [3, 2, 3, 127, 127, 9]);
    }

    #[test]
    fn the_rows_stored_apart_read_back_and_a_list_out_of_order_is_none() {
        let mut apart = [None; ROWS];
        for rows in [&[][..], &[0], &[127], &[0, 1, 64, 126, 127]] {
            for &row in rows { apart[row] = Some(row as u64 ^ 0x7ff8_0000_0000_0000); }
            let listed = exceptions_of(&apart, ROWS);
            assert!(listed.is_sorted());
            assert_eq!(apart_of(&listed, ROWS), Some(apart));
        }
        assert_eq!(apart_of(&[(3, 9)], 3), None, "past the page");
        assert_eq!(apart_of(&[(1, 9), (1, 9)], 3), None);
        assert_eq!(apart_of(&[(2, 9), (1, 9)], 3), None);
    }

    #[test]
    fn a_page_reads_back_and_its_width_holds_every_code() {
        let ends = [i64::MIN, i64::MAX, i64::MIN, 0, -1, i64::MAX, i64::MAX];
        let long: Vec<i64> = (0..ROWS as i64).map(|i| i * 1_000 + i % 7).collect();
        let pages: [&[i64]; 6] = [&[], &[5], &[5, -5], &[1, 2, 3, 4], &ends, &long];
        for rows in pages {
            let (delta, codes, width) = code_rows(rows);
            assert!(codes.iter().all(|&code| width == 64 || code >> width == 0));
            let read = rows_of(rows.first().copied().unwrap_or(0), delta, &codes, rows.len());
            assert_eq!(&read[..rows.len()], rows);
        }
        assert_eq!(code_rows(&[1, 2, 3, 4]).2, 0, "even steps need no bit");
        assert_eq!([0, 1, 2, 255, 256, u64::MAX].map(width_of), [0, 1, 2, 8, 9, 64]);
    }

    #[test]
    fn a_value_of_a_frame_reads_back_and_none_leads_out_of_range() {
        for (low, value) in [(i64::MIN, i64::MAX), (-1, 0), (7, 7)] {
            assert_eq!(raised(low, above(low, value)), Some(value));
        }
        assert_eq!(raised(i64::MAX, 1), None);
        assert_eq!(raised(0, u64::MAX), None);
    }
}
