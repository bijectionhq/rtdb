// What the readers and builders of columns rely on: they speak of rows, and never of a slot, a bit or an offset.

use crate::bit_run::bit;
use crate::page::{filled, fixed_span, leg_place, leg_row, long_row_span, row_span, rows_of, Bits, Page, Texts};
use std::ops::Range;
use vstd::prelude::*;

verus! {

/// The value itself.
pub open spec fn itself() -> spec_fn(i64) -> i64 { |value: i64| value }

/// The first `count` bits of a buffer.
pub open spec fn flags(bytes: Seq<u8>, count: int) -> Seq<bool> { Seq::new(count as nat, |at: int| bit(bytes, at)) }

/// The rows that a new array has, by its parts.
pub open spec fn built(cells: Seq<i64>, valid: Seq<u8>) -> Seq<Option<i64>> {
    rows_of(cells, Some(flags(valid, cells.len() as int)))
}

pub open spec fn blank(valid: Seq<u8>) -> bool { forall|at: int| 0 <= at < 8 * valid.len() ==> !#[trigger] bit(valid, at) }

}

/// COLUMN-PAGE-1. Two pages that are written one behind the other are an array whose rows are those of the first page and
/// then those of the second.
#[verus_spec(
    requires
        first.well(), second.well(), blank(old(valid)@),
        old(cells)@.len() == first.rows().len() + second.rows().len(), old(cells)@.len() <= 8 * old(valid)@.len(),
    ensures built(final(cells)@, final(valid)@) == first.rows() + second.rows(),
)]
fn pages_are_joined_row_by_row(first: Page<i64>, second: Page<i64>, cells: &mut [i64], valid: &mut [u8]) {
    let behind = first.len();
    let keep = {
        #[verus_spec(out => ensures out == value)]
        |value: i64| -> i64 { value }
    };
    proof_with! { Ghost(itself()) }
    let _ = first.put(cells, valid, 0, keep);
    proof_decl! { let ghost (told, marked) = (cells@, valid@); }
    proof_with! { Ghost(itself()) }
    let _ = second.put(cells, valid, behind, keep);
    proof! {
        let both = first.rows() + second.rows();
        assert forall|at: int| 0 <= at < both.len() implies #[trigger] built(cells@, valid@)[at] == both[at] by {
            assert(bit(valid@, at) == (filled(second.rows(), second.rows().len() as int, behind as int, at) || bit(marked, at)));
            if at < behind {
                assert(cells@[at] == told[at]);
            } else {
                assert(!filled(first.rows(), first.rows().len() as int, 0, at));
            }
        }
        assert(built(cells@, valid@) =~= both);
    }
}

/// COLUMN-PAGE-2. A fold that stops behind any row and goes on from there gives what one fold over all rows gives, so a
/// column may be read in windows.
#[verus_spec(out =>
    requires page.well(), at <= page.rows().len(),
    ensures out == page.rows().fold_left(start, |sum: u64, row: Option<i64>| mixed(sum, row)),
)]
fn windows_fold_as_the_whole(page: Page<i64>, at: usize, start: u64) -> u64 {
    let step = {
        #[verus_spec(out => ensures out == mixed(sum, row))]
        |sum: u64, row: Option<i64>| -> u64 { mix(sum, row) }
    };
    proof_decl! { let ghost meaning = |sum: u64, row: Option<i64>| mixed(sum, row); }
    let (front, back) = match (page.slice(0, at), page.slice(at, page.len())) {
        (Some(front), Some(back)) => (front, back),
        _ => return start,
    };
    proof_with! { Ghost(meaning) }
    let half = front.fold(start, step);
    proof_with! { Ghost(meaning) }
    let out = back.fold(half, step);
    proof! { page.rows().lemma_fold_left_split(start, meaning, at as int); }
    out
}

verus! {

/// A step that tells the order of the rows and their nulls.
pub open spec fn mixed(sum: u64, row: Option<i64>) -> u64 {
    match row { Some(value) => (sum ^ 1) ^ (value as u64), None => sum ^ 2 }
}

fn mix(sum: u64, row: Option<i64>) -> (out: u64)
    ensures out == mixed(sum, row),
{
    match row { Some(value) => (sum ^ 1) ^ (value as u64), None => sum ^ 2 }
}

/// COLUMN-PAGE-3. A page of parts reads each row as its cell, or as null by the bit of this row behind the bitmap's offset.
/// Parts that do not fit are refused.
fn parts_read_as_their_rows(cells: &[i64], bytes: &[u8], offset: usize, at: usize) -> (out: Option<Option<i64>>)
    requires at < cells@.len(),
    ensures
        out is Some == (offset + cells@.len() <= 8 * bytes@.len() && offset + cells@.len() <= usize::MAX),
        out matches Some(row) ==> row == if bit(bytes@, offset + at) { Some(cells@[at as int]) } else { None },
{
    let bits = match Bits::check(bytes, offset, cells.len()) { Ok(bits) => bits, Err(_) => return None };
    let page = match Page::check(cells, Some(bits)) { Ok(page) => page, Err(_) => return None };
    page.get(at)
}

/// COLUMN-PAGE-5. Two texts that follow one another are the bytes between the first offset of the one and the last offset of
/// the other: no byte is read twice and none is left out.
fn a_text_ends_where_the_next_begins(offsets: &[i32], bytes: &[u8], at: usize) -> (out: Option<(Vec<u8>, Vec<u8>)>)
    requires at + 2 < offsets@.len(),
    ensures out matches Some((one, next)) ==> 0 <= offsets@[at as int] <= offsets@[at + 2] <= bytes@.len()
        && one@ + next@ == bytes@.subrange(offsets@[at as int] as int, offsets@[at + 2] as int),
{
    let page = match Texts::check(offsets, bytes, None) { Ok(page) => page, Err(_) => return None };
    let (one, next) = match (page.get(at), page.get(at + 1)) {
        (Some(Some(one)), Some(Some(next))) => (one, next),
        _ => return None,
    };
    let out = (copied(one), copied(next));
    proof {
        assert(crate::page::spans(offsets@, at as int, bytes@.len() as int));
        assert(crate::page::spans(offsets@, at + 1, bytes@.len() as int));
        assert(one@ + next@ =~= bytes@.subrange(offsets@[at as int] as int, offsets@[at + 2] as int));
    }
    Some(out)
}

fn copied(text: &[u8]) -> (out: Vec<u8>)
    ensures out@ == text@,
{
    let mut out: Vec<u8> = Vec::new();
    let mut at = 0usize;
    while at < text.len()
        invariant at <= text@.len(), out@ == text@.take(at as int),
        decreases text@.len() - at,
    {
        out.push(text[at]);
        at += 1;
        proof { assert(out@ =~= text@.take(at as int)); }
    }
    proof { assert(text@.take(at as int) =~= text@); }
    out
}

/// COLUMN-PAGE-4. The children of two rows that follow one another never overlap, in a list by offsets and in one by width.
fn rows_share_no_child(offsets: &[i32], width: usize, held: usize, row: usize) -> (out: (Option<(Range<usize>, Range<usize>)>, Option<(Range<usize>, Range<usize>)>))
    requires row < usize::MAX,
    ensures
        out.0 matches Some((one, next)) ==> one.end == next.start && next.start <= next.end <= held,
        out.1 matches Some((one, next)) ==> one.end == next.start && next.start <= next.end <= held,
{
    let listed = match (row_span(offsets, row, held), row_span(offsets, row + 1, held)) {
        (Some(one), Some(next)) => Some((one, next)),
        _ => None,
    };
    proof { assert((row + 1) * width == row * width + width) by (nonlinear_arith); }
    let fixed = match (fixed_span(row, width, held), fixed_span(row + 1, width, held)) {
        (Some(one), Some(next)) => Some((one, next)),
        _ => None,
    };
    (listed, fixed)
}

/// COLUMN-PAGE-5. The read of a union's row is a cell of the leg that its id names, at the place that its offset names, and
/// a row whose leg or cell is not there has no read.
fn a_union_row_reads_its_leg(ids: &[i8], offsets: Option<&[i32]>, legs: &Vec<Vec<u64>>, row: usize) -> (out: Option<u64>)
    ensures
        out matches Some(cell) ==> {
            let at = leg_place(offsets, ids@.len() as int, row as int);
            &&& row < ids@.len() && 0 <= ids@[row as int] < legs@.len()
            &&& 0 <= at < legs@[ids@[row as int] as int]@.len()
            &&& cell == legs@[ids@[row as int] as int]@[at]
        },
{
    let held = |id: i8| -> (rows: Option<usize>)
        ensures
            rows matches Some(count) ==> 0 <= id < legs@.len() && count == legs@[id as int]@.len(),
    {
        if id >= 0 && (id as usize) < legs.len() { Some(legs[id as usize].len()) } else { None }
    };
    match leg_row(ids, offsets, row, held) {
        Some((id, at)) => Some(legs[id as usize][at]),
        None => None,
    }
}

/// COLUMN-PAGE-6. The same offsets name the same children, whether they are stored in 32 bits or in 64.
fn both_widths_name_the_same_children(offsets: &[i32], long: &[i64], row: usize, held: usize) -> (out: (Option<Range<usize>>, Option<Range<usize>>))
    requires offsets@.len() == long@.len(), forall|at: int| 0 <= at < offsets@.len() ==> #[trigger] long@[at] == offsets@[at],
    ensures
        (out.0 is Some) == (out.1 is Some),
        out.0 matches Some(one) ==> out.1->0.start == one.start && out.1->0.end == one.end,
{
    (row_span(offsets, row, held), long_row_span(long, row, held))
}

}
