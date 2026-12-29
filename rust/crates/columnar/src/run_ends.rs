//! Where each run of a run-end encoded column ends.
//!
//! A writer offers the rows in order and says of each whether it repeats the row before it. It keeps the value of each
//! row that opens a run. A reader takes the first end past its row, which is that row's own run.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RunEnds {
    /// The exclusive ends of the runs before the open one.
    closed: Vec<usize>,
    rows: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether row `row` opens a run: it is the first row, or does not repeat the one before it.
pub open spec fn opens(joins: Seq<bool>, row: int) -> bool { row == 0 || !joins[row] }

/// How many of the first `count` rows open a run.
pub open spec fn opened(joins: Seq<bool>, count: int) -> nat
    decreases count,
{
    if count <= 0 { 0 } else { opened(joins, count - 1) + if opens(joins, count - 1) { 1nat } else { 0nat } }
}

/// The run that row `row` lies in.
pub open spec fn run_of(joins: Seq<bool>, row: int) -> int { opened(joins, row + 1) - 1 }

/// The ends before a row's own run are not past the row, and the others are.
pub open spec fn separates(ends: Seq<usize>, joins: Seq<bool>) -> bool {
    forall|row: int, run: int| #![trigger run_of(joins, row), ends[run]]
        0 <= row < joins.len() && 0 <= run < ends.len() ==> (ends[run] <= row <==> run < run_of(joins, row))
}

pub proof fn opened_grows(joins: Seq<bool>, i: int, j: int)
    requires 0 <= i <= j,
    ensures opened(joins, i) <= opened(joins, j), i > 0 ==> opened(joins, i) >= 1,
    decreases j,
{
    if i < j { opened_grows(joins, i, j - 1); }
    else if i == 1 { reveal_with_fuel(opened, 2); }
    else if i > 1 { opened_grows(joins, i - 1, j - 1); }
}

proof fn opened_of_prefix(joins: Seq<bool>, next: bool, count: int)
    requires 0 <= count <= joins.len(),
    ensures opened(joins.push(next), count) == opened(joins, count),
    decreases count,
{
    if count > 0 { opened_of_prefix(joins, next, count - 1); }
}

impl RunEnds {
    pub closed spec fn rows(self) -> int { self.rows as int }

    /// The rows offered so far are those of `joins`.
    pub closed spec fn holds(self, joins: Seq<bool>) -> bool {
        &&& self.rows == joins.len()
        &&& self.closed.len() + (if joins.len() > 0 { 1int } else { 0int }) == opened(joins, joins.len() as int)
        &&& forall|run: int| 0 <= run < self.closed.len() ==> #[trigger] self.closed@[run] <= self.rows
        &&& separates(self.closed@, joins)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RunEnds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows() == 0, out.holds(Seq::empty())))]
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RunEnds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows() == 0, out.holds(Seq::empty())))]
    pub fn new() -> RunEnds { RunEnds { closed: Vec::new(), rows: 0 } }

    /// Offers the next row, which `joins` the row before it where the two hold one value. Whether it opens a run, whose
    /// value the caller keeps. The rows of an array are fewer than `usize::MAX`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).rows() < usize::MAX,
        ensures
            final(self).rows() == old(self).rows() + 1,
            out == (old(self).rows() == 0 || !joins),
            forall|rows: Seq<bool>| #[trigger] old(self).holds(rows) ==> final(self).holds(rows.push(joins)),
    ))]
    pub fn row(&mut self, joins: bool) -> bool {
        let opens = self.rows == 0 || !joins;
        if opens && self.rows > 0 { self.closed.push(self.rows); }
        self.rows += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rows: Seq<bool>| #[trigger] old(self).holds(rows) implies self.holds(rows.push(joins)) by {
                let all = rows.push(joins);
                let last = rows.len() as int;
                opened_of_prefix(rows, joins, last);
                assert(opened(all, last + 1) == opened(rows, last) + if opens { 1nat } else { 0nat });
                assert forall|row: int, run: int| #![trigger run_of(all, row), self.closed@[run]]
                    0 <= row < all.len() && 0 <= run < self.closed@.len()
                    implies (self.closed@[run] <= row <==> run < run_of(all, row)) by {
                    let before = old(self).closed@;
                    if run < before.len() { assert(self.closed@[run] == before[run]); }
                    if row < last {
                        opened_of_prefix(rows, joins, row + 1);
                        assert(run_of(all, row) == run_of(rows, row));
                        opened_grows(rows, row + 1, last);
                    }
                }
            }
        }
        opens
    }

    /// The exclusive end of each run.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.rows() > 0 ==> out@.len() > 0 && out@[out@.len() - 1] == self.rows(),
        forall|joins: Seq<bool>| #[trigger] self.holds(joins) ==>
            out.len() == opened(joins, joins.len() as int) && separates(out@, joins),
    ))]
    pub fn ends(self) -> Vec<usize> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = self; }
        let rows = self.rows;
        let mut ends = self.closed;
        if rows > 0 { ends.push(rows); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if rows > 0 {
                assert(ends@.len() > 0 && ends@[ends@.len() - 1] == rows);
            }
            assert forall|joins: Seq<bool>| #[trigger] held.holds(joins) implies
                ends.len() == opened(joins, joins.len() as int) && separates(ends@, joins) by {
                assert forall|row: int, run: int| #![trigger run_of(joins, row), ends@[run]]
                    0 <= row < joins.len() && 0 <= run < ends@.len()
                    implies (ends@[run] <= row <==> run < run_of(joins, row)) by {
                    opened_grows(joins, row + 1, joins.len() as int);
                    if run < held.closed@.len() { assert(ends@[run] == held.closed@[run]); }
                }
            }
        }
        ends
    }
}

/// The end of a run as a 16-bit index. `None` where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end <= i16::MAX,
        out matches Some(stored) ==> stored == end,
))]
pub(crate) fn run_end16(end: usize) -> Option<i16> {
    if end <= i16::MAX as usize { Some(end as i16) } else { None }
}

/// The end of a run as a 32-bit index. `None` where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end <= i32::MAX,
        out matches Some(stored) ==> stored == end,
))]
pub(crate) fn run_end32(end: usize) -> Option<i32> {
    if end <= i32::MAX as usize { Some(end as i32) } else { None }
}

/// The end of a run as a 64-bit index. `None` where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end <= i64::MAX,
        out matches Some(stored) ==> stored == end,
))]
pub(crate) fn run_end64(end: usize) -> Option<i64> {
    if end as u64 <= i64::MAX as u64 { Some(end as i64) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_end_fits_up_to_the_largest_index_of_its_width() {
        assert_eq!([32767, 32768].map(run_end16), [Some(i16::MAX), None]);
        assert_eq!([2147483647, 2147483648].map(run_end32), [Some(i32::MAX), None]);
        assert_eq!([i64::MAX as usize, i64::MAX as usize + 1].map(run_end64), [Some(i64::MAX), None]);
    }

    #[test]
    fn default_has_no_end_until_the_first_row() {
        assert!(RunEnds::default().ends().is_empty());
        let mut runs = RunEnds::default();
        assert!(runs.row(true));
        assert_eq!(runs.ends(), [1]);
    }

    #[test]
    fn a_repeated_tail_still_ends_at_the_logical_length() {
        let mut runs = RunEnds::new();
        assert!(runs.row(false));
        assert!(runs.row(false));
        assert!(!runs.row(true));
        assert!(!runs.row(true));
        assert_eq!(runs.ends(), [1, 4]);
    }

    #[test]
    fn the_first_end_past_a_row_is_its_runs() {
        for values in [vec![], vec![7], vec![7, 7, 8, 7, 7, 7], vec![1, 2, 3], vec![4, 4]] {
            let mut runs = RunEnds::new();
            let mut kept = Vec::new();
            for (row, value) in values.iter().enumerate() {
                if runs.row(row > 0 && values[row - 1] == *value) { kept.push(*value); }
            }
            let ends = runs.ends();
            assert_eq!(ends.len(), kept.len());
            for (row, value) in values.iter().enumerate() {
                assert_eq!(kept[ends.iter().position(|end| *end > row).unwrap()], *value);
            }
        }
    }
}
