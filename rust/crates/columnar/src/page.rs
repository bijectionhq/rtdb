//! The door between Arrow and this crate: the parts of an array are judged once, and only then read as rows.
//!
//! [`crate::parts`] takes an array apart into plain slices and decides nothing. A [`Page`] exists only where [`Page::check`]
//! found that the null bits cover every row, so a read of a page can neither leave its slices nor take the null of another
//! row. A page is a sequence of rows, each a value or a null, and every operation is stated over them:
//!
//! - [`Page::get`] and [`Page::slice`]: one row, and some of the rows.
//! - [`Page::fold`]: all rows from the first to the last, the nulls among them.
//! - [`Page::put`]: the rows through a function that no null reaches, written into the parts of a new array. One page after
//!   another is their concatenation.
//! - [`Texts`]: the same for rows of bytes, whose offsets must rise and stay inside the bytes.
//! - [`row_span`], [`long_row_span`] and [`fixed_span`]: the children of one row of a list, a map or a text.
//! - [`leg_row`]: the leg that a row of a union names, and its place there.
//!
//! Of a text only the offsets are judged and never the bytes: that they are UTF-8 is what Arrow found when it built the
//! array, and no second pass is made over them.
//!
//! `verification/verus/column_page` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use crate::builders::bit_run;
#[cfg(verus_keep_ghost)]
use crate::builders::bit_run::bit;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the parts of an array are no page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Flaw {
    /// The buffer of bits ends before its last bit.
    ShortBits,
    /// There are more null bits than rows, or fewer.
    NullCount,
    /// The offsets fall, leave the values, or are none at all.
    Offsets,
}

/// `len` bits of a buffer from the bit `offset` on.
#[derive(Clone, Copy)]
pub struct Bits<'a> { bytes: &'a [u8], offset: usize, len: usize }

/// The rows of a column whose values have a fixed width.
#[derive(Clone, Copy)]
pub struct Page<'a, T> { cells: &'a [T], valid: Option<Bits<'a>> }

/// The rows of a column of texts or binary values.
#[derive(Clone, Copy)]
pub struct Texts<'a> { offsets: &'a [i32], bytes: &'a [u8], valid: Option<Bits<'a>> }

#[cfg(verus_keep_ghost)]
verus! {

impl<'a> Bits<'a> {
    pub closed spec fn well(self) -> bool {
        self.offset + self.len <= 8 * self.bytes@.len() && self.offset + self.len <= usize::MAX
    }

    pub closed spec fn flags(self) -> Seq<bool> {
        Seq::new(self.len as nat, |at: int| bit(self.bytes@, self.offset + at))
    }
}

impl<'a, T> Page<'a, T> {
    pub closed spec fn well(self) -> bool {
        self.valid matches Some(valid) ==> valid.well() && valid.flags().len() == self.cells@.len()
    }

    pub closed spec fn rows(self) -> Seq<Option<T>> { rows_of(self.cells@, flags_of(self.valid)) }
}

impl<'a> Texts<'a> {
    pub closed spec fn well(self) -> bool {
        &&& rising_within(self.offsets@, self.bytes@.len() as int)
        &&& self.valid matches Some(valid) ==> valid.well() && valid.flags().len() == self.offsets@.len() - 1
    }

    pub closed spec fn rows(self) -> Seq<Option<Seq<u8>>> {
        texts_of(self.offsets@, self.bytes@, flags_of(self.valid))
    }
}

/// The children of row `row` lie among `held` ones, behind their start.
pub open spec fn spans(offsets: Seq<i32>, row: int, held: int) -> bool {
    0 <= offsets[row] <= offsets[row + 1] <= held
}

/// There is an offset behind each row, and the children of every row are there.
pub open spec fn rising_within(offsets: Seq<i32>, held: int) -> bool {
    0 < offsets.len() && forall|row: int| 0 <= row < offsets.len() - 1 ==> #[trigger] spans(offsets, row, held)
}

/// Each row is the bytes between its offsets, and is null where its flag is false.
pub open spec fn texts_of(offsets: Seq<i32>, bytes: Seq<u8>, valid: Option<Seq<bool>>) -> Seq<Option<Seq<u8>>> {
    Seq::new((offsets.len() - 1) as nat, |at: int|
        if valid is None || valid->0[at] { Some(bytes.subrange(offsets[at] as int, offsets[at + 1] as int)) } else { None })
}

pub open spec fn flags_of(valid: Option<Bits>) -> Option<Seq<bool>> {
    match valid { Some(valid) => Some(valid.flags()), None => None }
}

/// Each cell is a row, and is null where its flag is false. Without flags no row is null.
pub open spec fn rows_of<T>(cells: Seq<T>, valid: Option<Seq<bool>>) -> Seq<Option<T>> {
    Seq::new(cells.len(), |at: int| if valid is None || valid->0[at] { Some(cells[at]) } else { None })
}

/// The slot `slot` belongs to one of the first `count` rows, laid down from `at` on, and that row is no null.
pub open spec fn filled<T>(rows: Seq<Option<T>>, count: int, at: int, slot: int) -> bool {
    at <= slot < at + count && rows[slot - at] is Some
}

/// How many rows are null.
pub open spec fn missing<T>(rows: Seq<Option<T>>) -> nat
    decreases rows.len(),
{
    if rows.len() == 0 { 0 } else { missing(rows.drop_last()) + if rows.last() is Some { 0nat } else { 1nat } }
}

proof fn one_more<T>(rows: Seq<Option<T>>, done: int)
    requires 0 <= done < rows.len(),
    ensures missing(rows.take(done + 1)) == missing(rows.take(done)) + if rows[done] is Some { 0nat } else { 1nat },
{
    assert(rows.take(done + 1).drop_last() =~= rows.take(done));
}

proof fn none_missing<T>(rows: Seq<Option<T>>)
    requires forall|at: int| 0 <= at < rows.len() ==> #[trigger] rows[at] is Some,
    ensures missing(rows) == 0,
    decreases rows.len(),
{
    if rows.len() > 0 { none_missing(rows.drop_last()); }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Bits<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ok) == (offset + len <= 8 * bytes@.len() && offset + len <= usize::MAX),
            out matches Ok(bits) ==> bits.well() && bits.flags().len() == len
                && forall|at: int| 0 <= at < len ==> #[trigger] bits.flags()[at] == bit(bytes@, offset + at),
    ))]
    pub fn check(bytes: &'a [u8], offset: usize, len: usize) -> Result<Self, Flaw> {
        let end = match offset.checked_add(len) { Some(end) => end, None => return Err(Flaw::ShortBits) };
        if bit_run::bytes_for(end) > bytes.len() { return Err(Flaw::ShortBits); }
        Ok(Self { bytes, offset, len })
    }

    /// `None` past the last bit.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == if at < self.flags().len() { Some(self.flags()[at as int]) } else { None },
    ))]
    pub fn get(self, at: usize) -> Option<bool> {
        if at >= self.len { return None; }
        let place = self.offset + at;
        Some((self.bytes[place / 8] >> ((place % 8) as u8)) & 1u8 == 1u8)
    }

    /// The bits from `from` up to `to`, and `None` where they are not all there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            (out is Some) == (from <= to <= self.flags().len()),
            out matches Some(part) ==> part.well() && part.flags() == self.flags().subrange(from as int, to as int),
    ))]
    pub fn slice(self, from: usize, to: usize) -> Option<Self> {
        if from > to || to > self.len { return None; }
        let out = Self { bytes: self.bytes, offset: self.offset + from, len: to - from };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.flags() =~= self.flags().subrange(from as int, to as int)); }
        Some(out)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, T: Copy> Page<'a, T> {
    /// The page of `cells`, whose nulls are the clear ones of `valid`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires valid matches Some(valid) ==> valid.well(),
        ensures
            (out is Ok) == (valid matches Some(valid) ==> valid.flags().len() == cells@.len()),
            out matches Ok(page) ==> page.well() && page.rows() == rows_of(cells@, flags_of(valid)),
    ))]
    pub fn check(cells: &'a [T], valid: Option<Bits<'a>>) -> Result<Self, Flaw> {
        if let Some(valid) = valid {
            if valid.len != cells.len() { return Err(Flaw::NullCount); }
        }
        Ok(Self { cells, valid })
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.rows().len()))]
    pub fn len(self) -> usize { self.cells.len() }

    /// One row, and `None` past the last one.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == if at < self.rows().len() { Some(self.rows()[at as int]) } else { None },
    ))]
    pub fn get(self, at: usize) -> Option<Option<T>> {
        if at >= self.cells.len() { return None; }
        let held = match self.valid { Some(valid) => valid.get(at), None => Some(true) };
        match held {
            Some(true) => Some(Some(self.cells[at])),
            _ => Some(None),
        }
    }

    /// The rows from `from` up to `to`, and `None` where they are not all there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            (out is Some) == (from <= to <= self.rows().len()),
            out matches Some(part) ==> part.well() && part.rows() == self.rows().subrange(from as int, to as int),
    ))]
    pub fn slice(self, from: usize, to: usize) -> Option<Self> {
        if from > to || to > self.cells.len() { return None; }
        let valid = match self.valid { Some(valid) => valid.slice(from, to), None => None };
        let out = Self { cells: &self.cells[from..to], valid };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.rows() =~= self.rows().subrange(from as int, to as int)); }
        Some(out)
    }

    /// Every row from the first to the last, told to `step` with what the rows before it gave.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(meaning): Ghost<spec_fn(B, Option<T>) -> B>
        requires
            self.well(),
            forall|so_far: B, row: Option<T>| #[trigger] call_requires(step, (so_far, row)),
            forall|so_far: B, row: Option<T>, next: B| #[trigger] call_ensures(step, (so_far, row), next)
                ==> next == meaning(so_far, row),
        ensures out == self.rows().fold_left(start, meaning),
    ))]
    pub fn fold<B, F: Fn(B, Option<T>) -> B>(self, start: B, step: F) -> B {
        let mut so_far = start;
        let mut at = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.rows().take(0).len() == 0); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), at <= self.rows().len(), self.rows().len() == self.cells@.len(),
                forall|so_far: B, row: Option<T>| #[trigger] call_requires(step, (so_far, row)),
                forall|so_far: B, row: Option<T>, next: B| #[trigger] call_ensures(step, (so_far, row), next)
                    ==> next == meaning(so_far, row),
                so_far == self.rows().take(at as int).fold_left(start, meaning),
            decreases self.cells@.len() - at,
        ))]
        while at < self.cells.len() {
            let row = match self.get(at) { Some(row) => row, None => None };
            #[cfg(verus_keep_ghost)]
            proof! {
                let longer = self.rows().take(at + 1);
                assert(longer.drop_last() =~= self.rows().take(at as int));
                assert(longer.last() == row);
            }
            so_far = step(so_far, row);
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.rows().take(at as int) =~= self.rows()); }
        so_far
    }

    /// Writes the rows into the slots of a new array from the slot `at` on: `each` of a value, and its bit in `valid`. A
    /// null leaves its slot and its bit as they were, and `each` never sees it. Gives the count of the nulls.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(meaning): Ghost<spec_fn(T) -> U>
        requires
            self.well(),
            at + self.rows().len() <= old(cells)@.len(),
            at + self.rows().len() <= 8 * old(valid)@.len(),
            forall|value: T| #[trigger] call_requires(each, (value,)),
            forall|value: T, made: U| #[trigger] call_ensures(each, (value,), made) ==> made == meaning(value),
        ensures
            out == missing(self.rows()),
            final(cells)@.len() == old(cells)@.len(),
            final(valid)@.len() == old(valid)@.len(),
            forall|slot: int| 0 <= slot < old(cells)@.len() ==> #[trigger] final(cells)@[slot]
                == if filled(self.rows(), self.rows().len() as int, at as int, slot) { meaning(self.rows()[slot - at]->0) }
                    else { old(cells)@[slot] },
            forall|slot: int| 0 <= slot < 8 * old(valid)@.len() ==> #[trigger] bit(final(valid)@, slot)
                == (filled(self.rows(), self.rows().len() as int, at as int, slot) || bit(old(valid)@, slot)),
    ))]
    pub fn put<U, F: Fn(T) -> U>(self, cells: &mut [U], valid: &mut [u8], at: usize, each: F) -> usize {
        let mut done = 0;
        if self.valid.is_none() {
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    self.well(), self.valid is None, done <= self.cells@.len(), self.rows().len() == self.cells@.len(),
                    cells@.len() == old(cells)@.len(), at + self.cells@.len() <= cells@.len(),
                    forall|value: T| #[trigger] call_requires(each, (value,)),
                    forall|value: T, made: U| #[trigger] call_ensures(each, (value,), made) ==> made == meaning(value),
                    forall|slot: int| 0 <= slot < cells@.len() ==> #[trigger] cells@[slot]
                        == if filled(self.rows(), done as int, at as int, slot) { meaning(self.rows()[slot - at]->0) }
                            else { old(cells)@[slot] },
                decreases self.cells@.len() - done,
            ))]
            while done < self.cells.len() {
                cells[at + done] = each(self.cells[done]);
                done += 1;
            }
            bit_run::set_run(valid, at, at + self.cells.len());
            #[cfg(verus_keep_ghost)]
            proof! { none_missing(self.rows()); }
            return 0;
        }
        let mut nulls = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.rows().take(0).len() == 0); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), done <= self.cells@.len(), self.rows().len() == self.cells@.len(),
                nulls <= done, nulls == missing(self.rows().take(done as int)),
                cells@.len() == old(cells)@.len(), at + self.cells@.len() <= cells@.len(),
                valid@.len() == old(valid)@.len(), at + self.cells@.len() <= 8 * valid@.len(),
                forall|value: T| #[trigger] call_requires(each, (value,)),
                forall|value: T, made: U| #[trigger] call_ensures(each, (value,), made) ==> made == meaning(value),
                forall|slot: int| 0 <= slot < cells@.len() ==> #[trigger] cells@[slot]
                    == if filled(self.rows(), done as int, at as int, slot) { meaning(self.rows()[slot - at]->0) }
                        else { old(cells)@[slot] },
                forall|slot: int| 0 <= slot < 8 * valid@.len() ==> #[trigger] bit(valid@, slot)
                    == (filled(self.rows(), done as int, at as int, slot) || bit(old(valid)@, slot)),
            decreases self.cells@.len() - done,
        ))]
        while done < self.cells.len() {
            #[cfg(verus_keep_ghost)]
            proof! { one_more(self.rows(), done as int); }
            match self.get(done) {
                Some(Some(value)) => {
                    cells[at + done] = each(value);
                    bit_run::set(valid, at + done);
                }
                _ => { nulls += 1; }
            }
            done += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.rows().take(done as int) =~= self.rows()); }
        nulls
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Texts<'a> {
    /// The rows whose bytes stand between `offsets`, and whose nulls are the clear ones of `valid`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires valid matches Some(valid) ==> valid.well(),
        ensures
            (out is Ok) == (rising_within(offsets@, bytes@.len() as int)
                && (valid matches Some(valid) ==> valid.flags().len() == offsets@.len() - 1)),
            out matches Ok(page) ==> page.well() && page.rows() == texts_of(offsets@, bytes@, flags_of(valid)),
    ))]
    pub fn check(offsets: &'a [i32], bytes: &'a [u8], valid: Option<Bits<'a>>) -> Result<Self, Flaw> {
        if offsets.len() == 0 { return Err(Flaw::Offsets); }
        if let Some(valid) = valid {
            if valid.len != offsets.len() - 1 { return Err(Flaw::NullCount); }
        }
        let mut row = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                row < offsets@.len(),
                forall|other: int| 0 <= other < row ==> #[trigger] spans(offsets@, other, bytes@.len() as int),
            decreases offsets@.len() - row,
        ))]
        while row < offsets.len() - 1 {
            if row_span(offsets, row, bytes.len()).is_none() {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!spans(offsets@, row as int, bytes@.len() as int)); }
                return Err(Flaw::Offsets);
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(spans(offsets@, row as int, bytes@.len() as int)); }
            row += 1;
        }
        Ok(Self { offsets, bytes, valid })
    }

    /// The bytes of one row, and `None` past the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            (out is Some) == (at < self.rows().len()),
            out matches Some(row) ==> match row {
                Some(text) => self.rows()[at as int] == Some(text@),
                None => self.rows()[at as int] is None,
            },
    ))]
    pub fn get(self, at: usize) -> Option<Option<&'a [u8]>> {
        if at >= self.offsets.len() - 1 { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(spans(self.offsets@, at as int, self.bytes@.len() as int)); }
        let held = match self.valid { Some(valid) => valid.get(at), None => Some(true) };
        match held {
            Some(true) => Some(Some(&self.bytes[self.offsets[at] as usize..self.offsets[at + 1] as usize])),
            _ => Some(None),
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Where the cell of a union's row stands in its leg: where the offset of a dense union says, and in a sparse one in the row
/// itself. Below zero where the offsets are not one for each of the `rows` rows.
pub open spec fn leg_place(offsets: Option<&[i32]>, rows: int, row: int) -> int {
    match offsets {
        Some(offsets) => if offsets@.len() == rows { offsets@[row] as int } else { -1 },
        None => row,
    }
}

}

/// Where the children of row `row` stand among `held` children. `None` where the offsets name no such row, fall, or leave
/// the children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (row + 1 < offsets@.len() && 0 <= offsets@[row as int] <= offsets@[row + 1] <= held),
        out matches Some(span) ==> span.start == offsets@[row as int] && span.end == offsets@[row + 1],
))]
pub fn row_span(offsets: &[i32], row: usize, held: usize) -> Option<Range<usize>> {
    if offsets.len() == 0 || row >= offsets.len() - 1 { return None; }
    let (start, end) = (offsets[row], offsets[row + 1]);
    if start < 0 || end < start || end as usize > held { return None; }
    Some(start as usize..end as usize)
}

/// [`row_span`] over offsets of 64 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (row + 1 < offsets@.len() && 0 <= offsets@[row as int] <= offsets@[row + 1] <= held),
        out matches Some(span) ==> span.start == offsets@[row as int] && span.end == offsets@[row + 1],
))]
pub fn long_row_span(offsets: &[i64], row: usize, held: usize) -> Option<Range<usize>> {
    if offsets.len() == 0 || row >= offsets.len() - 1 { return None; }
    let (start, end) = (offsets[row], offsets[row + 1]);
    if start < 0 || end < start || end as u64 > held as u64 { return None; }
    Some(start as usize..end as usize)
}

/// The leg that row `row` of a union names, and the row of that leg where its cell stands. `held` gives the rows of a leg, or
/// none where the union has no such leg. `None` where there is no such row, or where it names no cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|id: i8| #[trigger] call_requires(held, (id,)),
    ensures
        out matches Some(cell) ==> {
            &&& row < ids@.len() && cell.0 == ids@[row as int]
            &&& cell.1 == leg_place(offsets, ids@.len() as int, row as int)
            &&& exists|rows: usize| cell.1 < rows && #[trigger] call_ensures(held, (cell.0,), Some(rows))
        },
        out is None ==> {
            ||| row >= ids@.len()
            ||| leg_place(offsets, ids@.len() as int, row as int) < 0
            ||| call_ensures(held, (ids@[row as int],), None)
            ||| exists|rows: usize| rows <= leg_place(offsets, ids@.len() as int, row as int)
                    && #[trigger] call_ensures(held, (ids@[row as int],), Some(rows))
        },
))]
pub fn leg_row<F: Fn(i8) -> Option<usize>>(ids: &[i8], offsets: Option<&[i32]>, row: usize, held: F) -> Option<(i8, usize)> {
    if row >= ids.len() { return None; }
    let id = ids[row];
    let at = match offsets {
        Some(offsets) => {
            if offsets.len() != ids.len() || offsets[row] < 0 { return None; }
            offsets[row] as usize
        }
        None => row,
    };
    match held(id) {
        Some(rows) => if at < rows { Some((id, at)) } else { None },
        None => None,
    }
}

/// Where the children of row `row` stand among `held` children, where each row has `width` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (row * width + width <= held),
        out matches Some(span) ==> span.start == row * width && span.end == row * width + width,
))]
pub fn fixed_span(row: usize, width: usize, held: usize) -> Option<Range<usize>> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(row * width >= 0) by (nonlinear_arith); }
    let start = match row.checked_mul(width) { Some(start) => start, None => return None };
    let end = match start.checked_add(width) { Some(end) => end, None => return None };
    if end > held { return None; }
    Some(start..end)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn page<'a>(cells: &'a [i64], valid: &'a [u8], offset: usize) -> Page<'a, i64> {
        Page::check(cells, Some(Bits::check(valid, offset, cells.len()).unwrap())).unwrap()
    }

    #[test]
    fn parts_that_do_not_fit_are_no_page() {
        assert_eq!(Bits::check(&[0xff], 1, 8).err(), Some(Flaw::ShortBits));
        assert_eq!(Bits::check(&[0xff], usize::MAX, 1).err(), Some(Flaw::ShortBits));
        let bits = Bits::check(&[0xff], 0, 3).unwrap();
        assert_eq!(Page::check(&[1i64, 2], Some(bits)).err(), Some(Flaw::NullCount));
    }

    #[test]
    fn a_page_reads_its_values_and_nulls_behind_an_offset() {
        // The rows' bits from the third on: 1, 0, 1.
        let page = page(&[7, 8, 9], &[0b10100], 2);
        assert_eq!([page.get(0), page.get(1), page.get(2), page.get(3)], [Some(Some(7)), Some(None), Some(Some(9)), None]);
        let part = page.slice(1, 3).unwrap();
        assert_eq!([part.get(0), part.get(1), part.get(2)], [Some(None), Some(Some(9)), None]);
        assert!(page.slice(2, 1).is_none() && page.slice(0, 4).is_none());
        assert_eq!(page.fold(1, |sum, row| sum * 10 + row.unwrap_or(0)), 1709);
    }

    #[test]
    fn texts_read_the_bytes_between_their_offsets() {
        let bits = Bits::check(&[0b101], 0, 3).unwrap();
        let texts = Texts::check(&[1, 3, 3, 4], b"xabcd", Some(bits)).unwrap();
        assert_eq!([texts.get(0), texts.get(1), texts.get(2), texts.get(3)], [Some(Some(&b"ab"[..])), Some(None), Some(Some(&b"c"[..])), None]);
        for offsets in [&[][..], &[0, 2, 1], &[0, 6], &[-1, 0]] {
            assert_eq!(Texts::check(offsets, b"xabcd", None).err(), Some(Flaw::Offsets), "{offsets:?}");
        }
        assert_eq!(Texts::check(&[0, 1], b"x", Some(bits)).err(), Some(Flaw::NullCount));
    }

    #[test]
    fn pages_are_written_one_behind_the_other() {
        let (mut cells, mut valid) = ([0; 5], [0]);
        assert_eq!(page(&[7, 8, 9], &[0b101], 0).put(&mut cells, &mut valid, 0, |value| value * 2), 1);
        assert_eq!(Page::check(&[5i64, 6], None).unwrap().put(&mut cells, &mut valid, 3, |value| value), 0);
        assert_eq!((cells, valid), ([14, 0, 18, 5, 6], [0b11101]));
    }

    #[test]
    fn a_span_stays_among_the_children() {
        assert_eq!([row_span(&[0, 2, 5], 1, 5), row_span(&[0, 2, 5], 1, 4), row_span(&[0, 2, 5], 2, 9)], [Some(2..5), None, None]);
        assert_eq!([row_span(&[], 0, 9), row_span(&[3, 1], 0, 9), row_span(&[-1, 1], 0, 9)], [None, None, None]);
        assert_eq!([fixed_span(2, 3, 9), fixed_span(2, 3, 8), fixed_span(usize::MAX, 2, 9)], [Some(6..9), None, None]);
    }

    #[test]
    fn long_offsets_are_judged_as_short_ones() {
        let (short, long) = ([0, 2, 2, 1, 9], [0i64, 2, 2, 1, 9]);
        for row in 0..6 { assert_eq!(long_row_span(&long, row, 5), row_span(&short, row, 5)); }
        assert_eq!(long_row_span(&[0, 1 << 40], 0, 5), None);
        assert_eq!(long_row_span(&[-1, 1], 0, 5), None);
    }

    #[test]
    fn a_union_row_names_a_cell_of_its_leg_or_none() {
        let held = |id: i8| match id { 2 => Some(3), 7 => Some(1), _ => None };
        let ids = [2i8, 7, 2, 4, 7, -1];
        let dense = |row| leg_row(&ids, Some(&[2, 0, -1, 0, 1, 0]), row, held);
        assert_eq!([dense(0), dense(1)], [Some((2, 2)), Some((7, 0))]);
        assert_eq!([dense(2), dense(3), dense(4), dense(5), dense(6)], [None; 5]);
        assert_eq!([leg_row(&ids, None, 0, held), leg_row(&ids, None, 1, held)], [Some((2, 0)), None]);
        assert_eq!(leg_row(&ids, Some(&[0]), 0, held), None);
    }
}
