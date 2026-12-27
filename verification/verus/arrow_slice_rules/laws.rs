// Why the bytes of a slice do not depend on the column that it was cut from.

use crate::sequence::rank;
use crate::slice_step;
use crate::slice_rules::{cleaned_last_byte, in_front, leg_spans, moved_offset};
use vstd::prelude::*;

verus! {

proof fn a_child_range_stays_within_its_parent(a: usize, b: usize, c: usize, len: usize, depth: usize)
    requires slice_step::valid(a, c, len, depth), a <= b <= c,
    ensures
        slice_step::valid(a, b, len, depth),
        slice_step::valid(b, c, len, depth),
        slice_step::size((b - a) + (c - b)) == Some((c - a) as usize),
{
}

proof fn a_nonempty_reused_run_starts_at_zero(start: usize, end: usize, last: usize)
    requires slice_step::reusable(start, end, Some(last)),
    ensures start == 0, last == end,
{
}

/// ARROW-SLICE-RULES-1: a list has as many values in the slice as in the column, and a slice that stands alone begins at 0.
fn a_list_keeps_its_length(from: usize, to: usize, first: usize, before: usize)
    requires first <= from <= to,
{
    let start = moved_offset(from, first, before);
    let end = moved_offset(to, first, before);
    if let (Some(start), Some(end)) = (start, end) {
        assert(start <= end && end - start == to - from);
    }
    let own = moved_offset(first, first, 0);
    assert(own == Some(0usize));
}

/// ARROW-SLICE-RULES-3: in the leg of a slice that stands alone a row lies behind the rows in front of it that name the
/// same leg, wherever the slice was cut, and the leg has a place for it.
fn a_row_finds_its_value(tags: &[i8], places: &[i32], row: usize)
    requires row < tags@.len(),
{
    if let Some((starts, ends)) = leg_spans(tags, places) {
        let tag = tags[row];
        let place = places[row] as usize;
        let own = moved_offset(place, starts[tag as usize], 0);
        assert(own matches Some(own) && own == rank(tags@, tag, row as int));
        assert(starts@[tag as int] <= place < ends@[tag as int]);
    }
}

/// The byte that is written: the cleaned one, or the one that was clean.
fn written(last: u8, rows: usize) -> (out: u8)
    ensures forall|at: u8| at < 8 ==> (#[trigger] (out >> at) & 1u8 == 1u8 <==> in_front(rows, at) && (last >> at) & 1u8 == 1u8),
{
    match cleaned_last_byte(last, rows) { Some(clean) => clean, None => last }
}

/// ARROW-SLICE-RULES-2: two bitmaps that say the same of their rows are written with the same last byte.
fn equal_rows_have_equal_last_bytes(a: u8, b: u8, rows: usize)
    requires forall|at: u8| at < 8 && in_front(rows, at) ==> (#[trigger] (a >> at) & 1u8 == 1u8 <==> (b >> at) & 1u8 == 1u8),
{
    let x = written(a, rows);
    let y = written(b, rows);
    proof {
        assert forall|at: u8| at < 8 implies (#[trigger] (x >> at) & 1u8 == 1u8 <==> (y >> at) & 1u8 == 1u8) by {
            if in_front(rows, at) { assert((a >> at) & 1u8 == 1u8 <==> (b >> at) & 1u8 == 1u8); }
        }
        let same = |at: u8| (x >> at) & 1u8 == 1u8 <==> (y >> at) & 1u8 == 1u8;
        assert(same(0) && same(1) && same(2) && same(3) && same(4) && same(5) && same(6) && same(7));
        assert(x == y) by (bit_vector)
            requires
                (x >> 0u8) & 1u8 == 1u8 <==> (y >> 0u8) & 1u8 == 1u8, (x >> 1u8) & 1u8 == 1u8 <==> (y >> 1u8) & 1u8 == 1u8,
                (x >> 2u8) & 1u8 == 1u8 <==> (y >> 2u8) & 1u8 == 1u8, (x >> 3u8) & 1u8 == 1u8 <==> (y >> 3u8) & 1u8 == 1u8,
                (x >> 4u8) & 1u8 == 1u8 <==> (y >> 4u8) & 1u8 == 1u8, (x >> 5u8) & 1u8 == 1u8 <==> (y >> 5u8) & 1u8 == 1u8,
                (x >> 6u8) & 1u8 == 1u8 <==> (y >> 6u8) & 1u8 == 1u8, (x >> 7u8) & 1u8 == 1u8 <==> (y >> 7u8) & 1u8 == 1u8;
    }
    assert(x == y);
}

}
