//! Whether the buffers of a column hold anything that its rows do not show.
//!
//! Arrow lets any bytes lie under a null, behind the rows of a bitmap and in a leg that no row names. A value that
//! became null could stay there. A buffer that passes here holds zero, and no length, in all of these places, so its
//! bytes follow from its rows. `verification/verus/under_null` mounts this file.

#![allow(unexpected_cfgs)]

use crate::page::Bits;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type OffsetOf<O> = spec_fn(O) -> int;

/// `read` answers according to `meaning`.
pub open spec fn reads_offset<O, F: Fn(&O) -> usize>(read: F, meaning: OffsetOf<O>) -> bool {
    forall|offset: &O, said: usize| #[trigger] call_ensures(read, (offset,), said) ==> said == meaning(*offset)
}

/// No bit is set from `end` on in the byte that holds it.
pub open spec fn clean_from(bytes: Seq<u8>, end: int) -> bool {
    end % 8 != 0 ==> end / 8 < bytes.len()
        && forall|at: u8| end % 8 <= at < 8 ==> (#[trigger] (bytes[end / 8] >> at)) & 1u8 != 1u8
}

/// Every cell of a row that is not shown is zero. A cell has `width` bytes.
pub open spec fn zero_under_nulls(cells: Seq<u8>, width: int, shown: Seq<bool>) -> bool {
    forall|row: int, at: int| 0 <= row < shown.len() && !#[trigger] shown[row] && row * width <= at < row * width + width
        ==> #[trigger] cells[at] == 0
}

/// No row is marked that is not shown.
pub open spec fn marks_only(marks: Seq<bool>, shown: Seq<bool>) -> bool {
    forall|row: int| 0 <= row < shown.len() && !#[trigger] shown[row] ==> !marks[row]
}

/// A row that is not shown has no values.
pub open spec fn empty_under_nulls<O>(offsets: Seq<O>, meaning: spec_fn(O) -> int, shown: Seq<bool>) -> bool {
    forall|row: int| 0 <= row < shown.len() && !#[trigger] shown[row] ==> meaning(offsets[row]) == meaning(offsets[row + 1])
}

/// How many of the first `end` rows name `leg`.
#[verifier::opaque]
pub open spec fn named(tags: Seq<i8>, leg: i8, end: int) -> int
    decreases end,
{
    if end <= 0 { 0 } else { named(tags, leg, end - 1) + if tags[end - 1] == leg { 1int } else { 0 } }
}

/// The rows of a leg lie in the leg in their order, without a gap. Only the leg that takes them has rows that are not shown.
pub open spec fn packed(tags: Seq<i8>, places: Seq<i32>, leg: i8, shown: Seq<bool>, takes_hidden: bool) -> bool {
    forall|row: int| 0 <= row < tags.len() && #[trigger] tags[row] == leg
        ==> places[row] == named(tags, leg, row) && (shown[row] || takes_hidden)
}

/// Without a bitmap every row is shown.
pub open spec fn shown_of(shown: Option<Bits<'_>>, rows: nat) -> Seq<bool> {
    match shown { Some(shown) => shown.flags(), None => Seq::new(rows, |row: int| true) }
}

/// Row `row` of a slice from `start` lies in front of `end`.
pub open spec fn ends_behind(start: int, row: int, end: int) -> bool { start + row < end }

/// Row `row` of a slice from `start` lies in run `run`.
pub open spec fn in_run<O>(ends: Seq<O>, meaning: spec_fn(O) -> int, start: int, run: int, row: int) -> bool {
    &&& run > 0 ==> meaning(ends[run - 1]) <= start + row
    &&& start + row < meaning(ends[run])
}

}

/// Whether `bits` has one bit for each of `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires bits.well(), ensures out == (bits.flags().len() == rows)))]
fn one_for_each(bits: Bits<'_>, rows: usize) -> bool {
    if bits.get(rows).is_some() { return false; }
    rows == 0 || bits.get(rows - 1).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires bits.well(), row < bits.flags().len(), ensures out == bits.flags()[row as int]))]
fn flag(bits: Bits<'_>, row: usize) -> bool {
    match bits.get(row) { Some(flag) => flag, None => false }
}

/// Whether no bit is set behind the last one of a bitmap that ends at the bit `end`, in the byte that it ends in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clean_from(bytes@, end as int)))]
pub(crate) fn ends_clean(bytes: &[u8], end: usize) -> bool {
    let mut bit = (end % 8) as u8;
    if bit == 0 { return true; }
    if end / 8 >= bytes.len() { return false; }
    let last = bytes[end / 8];
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            end % 8 != 0, end % 8 <= bit <= 8, end / 8 < bytes@.len(), last == bytes@[end as int / 8],
            forall|at: u8| end % 8 <= at < bit ==> (#[trigger] (last >> at)) & 1u8 != 1u8,
        decreases 8 - bit,
    ))]
    while bit < 8 {
        if (last >> bit) & 1 == 1 { return false; }
        bit += 1;
    }
    true
}

/// Whether each row has a cell of `width` bytes, and the cells of the rows that are not shown are zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shown.well(),
    ensures out == (shown.flags().len() == rows && cells@.len() == rows * width && zero_under_nulls(cells@, width as int, shown.flags())),
))]
pub(crate) fn cells_are_clear(cells: &[u8], width: usize, rows: usize, shown: Bits<'_>) -> bool {
    if !one_for_each(shown, rows) { return false; }
    let mut row = 0;
    let mut start = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            shown.well(), row <= rows, rows == shown.flags().len(), start == row * width, start <= cells@.len(),
            forall|r: int, at: int| 0 <= r < row && !#[trigger] shown.flags()[r] && r * width <= at < r * width + width
                ==> #[trigger] cells@[at] == 0,
        decreases rows - row,
    ))]
    while row < rows {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((row + 1) * width == row * width + width) by (nonlinear_arith);
            assert((row + 1) * width <= rows * width) by (nonlinear_arith) requires row + 1 <= rows;
        }
        if width > cells.len() - start { return false; }
        let end = start + width;
        if !flag(shown, row) {
            let mut at = start;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    start <= at <= end <= cells@.len(), start == row * width, end == start + width,
                    row < shown.flags().len(), !shown.flags()[row as int],
                    forall|i: int| start <= i < at ==> #[trigger] cells@[i] == 0,
                decreases end - at,
            ))]
            while at < end {
                if cells[at] != 0 { return false; }
                at += 1;
            }
        }
        start = end;
        row += 1;
    }
    start == cells.len()
}

/// Whether both have a flag for each of `rows`, and `marks` marks none that is not shown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires marks.well(), shown.well(),
    ensures out == (marks.flags().len() == rows && shown.flags().len() == rows && marks_only(marks.flags(), shown.flags())),
))]
pub(crate) fn marks_are_clear(marks: Bits<'_>, rows: usize, shown: Bits<'_>) -> bool {
    if !one_for_each(marks, rows) || !one_for_each(shown, rows) { return false; }
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            marks.well(), shown.well(), marks.flags().len() == rows, rows == shown.flags().len(), row <= rows,
            forall|r: int| 0 <= r < row && !#[trigger] shown.flags()[r] ==> !marks.flags()[r],
        decreases rows - row,
    ))]
    while row < rows {
        if !flag(shown, row) && flag(marks, row) { return false; }
        row += 1;
    }
    true
}

/// Whether `offsets` bound the rows of `shown`, and those that are not shown have no length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        shown.well(),
        forall|offset: &O| #[trigger] call_requires(read, (offset,)),
    ensures
        forall|meaning: OffsetOf<O>| #[trigger] reads_offset(read, meaning) ==>
            out == (offsets@.len() == shown.flags().len() + 1 && empty_under_nulls(offsets@, meaning, shown.flags())),
))]
pub(crate) fn offsets_are_clear<O, F: Fn(&O) -> usize>(offsets: &[O], shown: Bits<'_>, read: F) -> bool {
    if offsets.len() == 0 { return false; }
    let rows = offsets.len() - 1;
    if !one_for_each(shown, rows) { return false; }
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            shown.well(), offsets@.len() == rows + 1, rows == shown.flags().len(), row <= rows,
            forall|offset: &O| #[trigger] call_requires(read, (offset,)),
            forall|meaning: OffsetOf<O>| #[trigger] reads_offset(read, meaning) ==>
                forall|r: int| 0 <= r < row && !#[trigger] shown.flags()[r] ==> meaning(offsets@[r]) == meaning(offsets@[r + 1]),
        decreases rows - row,
    ))]
    while row < rows {
        if !flag(shown, row) && read(&offsets[row]) != read(&offsets[row + 1]) { return false; }
        row += 1;
    }
    true
}

/// Whether every byte in front of the first text and behind the last one is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> first <= last <= texts@.len()
        && forall|at: int| 0 <= at < texts@.len() && !(first <= at < last) ==> #[trigger] texts@[at] == 0,
))]
pub(crate) fn zero_outside(texts: &[u8], first: usize, last: usize) -> bool {
    if first > last || last > texts.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= texts@.len(), first <= last <= texts@.len(),
            at <= first || last <= at,
            forall|before: int| 0 <= before < at && !(first <= before < last) ==> #[trigger] texts@[before] == 0,
        decreases texts@.len() - at,
    ))]
    while at < texts.len() {
        if at == first && first < last {
            at = last;
        } else {
            if texts[at] != 0 { return false; }
            at += 1;
        }
    }
    true
}

/// Which rows of a leg are shown, in the order in which they lie in the leg. `None` where they do not lie in the order of
/// the column without a gap, or where a row that is not shown names a leg that does not take it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shown matches Some(shown) ==> shown.well(),
    ensures
        ({
            let flags = shown_of(shown, tags@.len());
            let fits = places@.len() == tags@.len() && flags.len() == tags@.len();
            &&& (out is Some) == (fits && packed(tags@, places@, leg, flags, takes_hidden))
            &&& out matches Some(rows) ==> rows@.len() == named(tags@, leg, tags@.len() as int)
                && forall|row: int| 0 <= row < tags@.len() && #[trigger] tags@[row] == leg
                    ==> 0 <= named(tags@, leg, row) < rows@.len() && rows@[named(tags@, leg, row)] == flags[row]
        }),
))]
pub(crate) fn leg_rows(tags: &[i8], places: &[i32], leg: i8, shown: Option<Bits<'_>>, takes_hidden: bool) -> Option<Vec<bool>> {
    if places.len() != tags.len() { return None; }
    let fits = match shown { Some(shown) => one_for_each(shown, tags.len()), None => true };
    if !fits { return None; }
    let mut rows = Vec::new();
    let mut row = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(named(tags@, leg, 0) == 0) by { reveal(named); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            places@.len() == tags@.len(), row <= tags@.len(), rows@.len() == named(tags@, leg, row as int), rows@.len() <= row,
            shown matches Some(shown) ==> shown.well() && shown.flags().len() == tags@.len(),
            forall|r: int| 0 <= r < row && #[trigger] tags@[r] == leg ==> {
                &&& places@[r] == named(tags@, leg, r)
                &&& shown_of(shown, tags@.len())[r] || takes_hidden
                &&& 0 <= named(tags@, leg, r) < rows@.len()
                &&& rows@[named(tags@, leg, r)] == shown_of(shown, tags@.len())[r]
            },
        decreases tags@.len() - row,
    ))]
    while row < tags.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(named(tags@, leg, row + 1) == named(tags@, leg, row as int) + if tags@[row as int] == leg { 1int } else { 0 }) by {
                reveal(named);
            }
        }
        if tags[row] == leg {
            let place = places[row];
            let seen = match shown { Some(shown) => flag(shown, row), None => true };
            if place < 0 || place as usize != rows.len() || !(seen || takes_hidden) { return None; }
            rows.push(seen);
        }
        row += 1;
    }
    Some(rows)
}

/// Which runs hold only rows that are shown, where the column is a slice of `rows` from `start` and the ends of the runs
/// rise. `None` where `shown` has another number of rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        shown.well(),
        forall|end: &O| #[trigger] call_requires(read, (end,)),
    ensures
        (out is Some) == (shown.flags().len() == rows),
        out matches Some(out) ==> out@.len() == ends@.len() && forall|meaning: OffsetOf<O>| #[trigger] reads_offset(read, meaning) ==>
            ((forall|i: int, j: int| 0 <= i < j < ends@.len() ==> meaning(#[trigger] ends@[i]) < meaning(#[trigger] ends@[j]))
            ==> forall|run: int, row: int| 0 <= run < ends@.len() && 0 <= row < shown.flags().len()
                && #[trigger] in_run(ends@, meaning, start as int, run, row) && !shown.flags()[row] ==> !out@[run]),
))]
pub(crate) fn shown_runs<O, F: Fn(&O) -> usize>(ends: &[O], start: usize, rows: usize, shown: Bits<'_>, read: F) -> Option<Vec<bool>> {
    if !one_for_each(shown, rows) { return None; }
    let mut runs: Vec<bool> = Vec::new();
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            shown.well(), rows == shown.flags().len(), row <= rows, runs@.len() <= ends@.len(),
            forall|end: &O| #[trigger] call_requires(read, (end,)),
            runs@.len() == 0 ==> row == 0,
            forall|meaning: OffsetOf<O>| #[trigger] reads_offset(read, meaning)
                && (forall|i: int, j: int| 0 <= i < j < ends@.len() ==> meaning(#[trigger] ends@[i]) < meaning(#[trigger] ends@[j])) ==> {
                &&& (runs@.len() > 0 ==> forall|r: int| 0 <= r < row ==> #[trigger] ends_behind(start as int, r, meaning(ends@[runs@.len() - 1])))
                &&& (forall|run: int, r: int| 0 <= run < runs@.len() && 0 <= r < shown.flags().len()
                    && #[trigger] in_run(ends@, meaning, start as int, run, r) && !shown.flags()[r] ==> !runs@[run])
            },
        decreases ends@.len() - runs@.len(),
    ))]
    while runs.len() < ends.len() {
        let run = runs.len();
        let end = read(&ends[run]);
        let stop = if end > start { end - start } else { 0 };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost first = row; }
        let mut all = true;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                shown.well(), rows == shown.flags().len(), first <= row <= rows,
                row == first || row <= stop,
                all ==> forall|r: int| first <= r < row ==> #[trigger] shown.flags()[r],
            decreases rows - row,
        ))]
        while row < rows && row < stop {
            if !flag(shown, row) { all = false; }
            row += 1;
        }
        runs.push(all);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|meaning: OffsetOf<O>| #[trigger] reads_offset(read, meaning)
                && (forall|i: int, j: int| 0 <= i < j < ends@.len() ==> meaning(#[trigger] ends@[i]) < meaning(#[trigger] ends@[j])) implies {
                &&& (forall|r: int| 0 <= r < row ==> #[trigger] ends_behind(start as int, r, meaning(ends@[run as int])))
                &&& (forall|r: int| 0 <= r < shown.flags().len() && #[trigger] in_run(ends@, meaning, start as int, run as int, r)
                    && !shown.flags()[r] ==> !all)
            } by {
                if run > 0 { assert(meaning(ends@[run - 1]) < meaning(ends@[run as int])); }
                assert forall|r: int| 0 <= r < row implies #[trigger] ends_behind(start as int, r, meaning(ends@[run as int])) by {
                    if r >= first { assert(r < stop); } else { assert(ends_behind(start as int, r, meaning(ends@[run - 1]))); }
                }
                assert forall|r: int| 0 <= r < shown.flags().len() && #[trigger] in_run(ends@, meaning, start as int, run as int, r)
                    && !shown.flags()[r] implies !all by {
                    if r < first { assert(ends_behind(start as int, r, meaning(ends@[run - 1]))); }
                    assert(r < stop);
                }
            }
        }
    }
    Some(runs)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn shown(bits: &[u8], rows: usize) -> Bits<'_> { Bits::check(bits, 0, rows).unwrap() }

    #[test]
    fn a_cell_under_a_null_is_zero() {
        let rows = [0b101];
        assert!(cells_are_clear(&[1, 2, 0, 0, 5, 6], 2, 3, shown(&rows, 3)));
        assert!(!cells_are_clear(&[1, 2, 0, 4, 5, 6], 2, 3, shown(&rows, 3)));
        assert!(!cells_are_clear(&[1, 2, 0, 0, 5], 2, 3, shown(&rows, 3)));
        assert!(!cells_are_clear(&[0, 0], 1, 2, shown(&rows, 3)));
    }

    #[test]
    fn bits_and_lengths_under_a_null_are_none() {
        let rows = [0b101];
        assert!(marks_are_clear(shown(&[0b100], 3), 3, shown(&rows, 3)));
        assert!(!marks_are_clear(shown(&[0b010], 3), 3, shown(&rows, 3)));
        assert!(offsets_are_clear(&[0, 2, 2, 5], shown(&rows, 3), |end| *end));
        assert!(!offsets_are_clear(&[0, 2, 3, 5], shown(&rows, 3), |end| *end));
        assert!(ends_clean(&rows, 3) && !ends_clean(&rows, 2) && ends_clean(&[0xff], 8));
    }

    #[test]
    fn a_leg_holds_the_rows_that_name_it_in_their_order() {
        let tags = [4, 7, 4, 4];
        assert_eq!(leg_rows(&tags, &[0, 0, 1, 2], 4, None, true), Some(vec![true; 3]));
        assert_eq!(leg_rows(&tags, &[0, 0, 2, 1], 4, None, true), None);
        let rows = [0b1011];
        assert_eq!(leg_rows(&tags, &[0, 0, 1, 2], 4, Some(shown(&rows, 4)), true), Some(vec![true, false, true]));
        assert_eq!(leg_rows(&tags, &[0, 0, 1, 2], 4, Some(shown(&rows, 4)), false), None);
    }

    #[test]
    fn a_run_is_shown_where_all_of_its_rows_are() {
        let rows = [0b10111];
        assert_eq!(shown_runs(&[2, 4, 5], 0, 5, shown(&rows, 5), |end| *end), Some(vec![true, false, true]));
        assert_eq!(shown_runs(&[2, 4, 9], 3, 2, shown(&[0b10], 2), |end| *end), Some(vec![true, false, true]));
    }
}
