//! Rows that lie in runs, one after another, and the run that holds a row.
//!
//! A view of a page keeps what it knows of its rows once for each run: the page they come from, the span of an outer row
//! or the list whose elements they are. Verus area `row_runs` proves that a row is placed in the one run that holds it.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_storage_encoding::algebra::cut;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

struct RowRun<T> {
    /// The rows up to the end of this run.
    end: usize,
    item: T,
}

/// Runs of rows from row 0 on, without a gap. A run may be empty.
pub struct RowRuns<T> {
    runs: Vec<RowRun<T>>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub type PlacedOf<T> = spec_fn(T) -> int;

// lean-link: column_charge = RTDB.Read.ColumnCharge.runDeficit
pub open spec fn additional_runs_spec(current: nat, target: nat) -> nat {
    if current < target { (target - current) as nat } else { 0 }
}

impl<T> RowRuns<T> {
    /// How many runs there are.
    pub closed spec fn size(self) -> int { self.runs@.len() as int }

    /// The rows up to the end of `run`, and none before the first run.
    pub closed spec fn ends(self, run: int) -> int {
        if 0 <= run < self.runs@.len() { self.runs@[run].end as int } else { 0 }
    }

    pub open spec fn starts(self, run: int) -> int { if run <= 0 { 0 } else { self.ends(run - 1) } }

    pub open spec fn total(self) -> int { self.starts(self.size()) }

    pub closed spec fn items(self) -> Seq<T> { self.runs@.map_values(|run: RowRun<T>| run.item) }

    /// No run ends before an earlier one.
    pub open spec fn well(self) -> bool {
        &&& self.size() >= 0
        &&& forall|run: int| 0 <= run < self.size() ==> 0 <= #[trigger] self.ends(run)
        &&& forall|a: int, b: int| 0 <= a <= b < self.size() ==> #[trigger] self.ends(a) <= #[trigger] self.ends(b)
    }

    /// `run` holds `row`.
    pub open spec fn holds(self, run: int, row: int) -> bool {
        0 <= run < self.size() && self.starts(run) <= row < self.ends(run)
    }
}

proof fn one_run<T>(runs: RowRuns<T>, a: int, b: int, row: int)
    requires runs.well(), runs.holds(a, row), runs.holds(b, row),
    ensures a == b,
{
    if a < b { assert(runs.ends(a) <= runs.ends(b - 1)); }
    if b < a { assert(runs.ends(b) <= runs.ends(a - 1)); }
}

}

/// A full vector must be charged for growth before the next push, including the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> count == capacity,
        out matches Some(recorded) ==> recorded == capacity,
))]
pub fn filled_runs(count: usize, capacity: usize) -> Option<usize> {
    if count == capacity { Some(capacity) } else { None }
}

/// Vec::reserve_exact takes the increment from the length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == additional_runs_spec(current as nat, target as nat),
        target <= current + out <= usize::MAX,
        out > 0 ==> current + out == target,
))]
pub fn additional_runs(current: usize, target: usize) -> usize {
    if current < target { target - current } else { 0 }
}

/// How many of the `length` rows from `first` on lie before `row`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if row <= first { 0int } else if row - first <= length { row - first } else { length as int },
))]
fn offset(row: usize, first: usize, length: usize) -> usize {
    if row <= first { return 0; }
    let before = row - first;
    if before <= length { before } else { length }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::indexing_slicing, reason = "A caller names a run that it found here, and another one must not read as a run without rows.")]
impl<T> RowRuns<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.well(), out.size() == 0, out.total() == 0, out.items().len() == 0,
    ))]
    pub fn new() -> Self { Self { runs: Vec::new() } }

    /// Reserving room for runs leaves the row sequence empty.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.well(), out.size() == 0, out.total() == 0, out.items().len() == 0,
    ))]
    pub fn with_capacity(runs: usize) -> Self { Self { runs: Vec::with_capacity(runs) } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.size()))]
    pub fn count(&self) -> usize { self.runs.len() }

    /// All rows of the runs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.total()))]
    pub fn rows(&self) -> usize {
        let count = self.runs.len();
        if count == 0 { 0 } else { self.runs[count - 1].end }
    }

    /// The first row of `run`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires run <= self.size(), ensures out == self.starts(run as int)))]
    pub fn start(&self, run: usize) -> usize {
        if run == 0 { 0 } else { self.runs[run - 1].end }
    }

    /// The row past the last one of `run`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires run < self.size(), ensures out == self.ends(run as int)))]
    pub fn end(&self, run: usize) -> usize { self.runs[run].end }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), run < self.size(),
        ensures out == self.ends(run as int) - self.starts(run as int),
    ))]
    pub fn length(&self, run: usize) -> usize {
        let start = self.start(run);
        #[cfg(verus_keep_ghost)]
        proof! { if run > 0 { assert(self.ends(run - 1) <= self.ends(run as int)); } }
        self.runs[run].end - start
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires run < self.size(), ensures *out == self.items()[run as int]))]
    pub fn item(&self, run: usize) -> &T { &self.runs[run].item }

    /// Whether the rows before `end` lie in `run` or before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (run < self.size() && end <= self.ends(run as int))))]
    pub fn reaches(&self, run: usize, end: usize) -> bool {
        run < self.runs.len() && end <= self.runs[run].end
    }

    /// The places in `run` of its rows among the rows `start..end`: from the first number up to the second.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), run < self.size(), start <= end,
        ensures
            out.0 <= out.1 <= self.ends(run as int) - self.starts(run as int),
            forall|row: int| #[trigger] self.holds(run as int, row) ==>
                ((start <= row < end) <==> (out.0 <= row - self.starts(run as int) < out.1)),
    ))]
    pub fn part(&self, run: usize, start: usize, end: usize) -> (usize, usize) {
        let first = self.start(run);
        let length = self.length(run);
        (offset(start, first, length), offset(end, first, length))
    }

    /// The run that holds `row`, or the number of runs where none does.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out <= self.size(), self.starts(out as int) <= row,
            row < self.total() ==> self.holds(out as int, row as int),
            row >= self.total() ==> out == self.size(),
    ))]
    pub fn at(&self, row: usize) -> usize {
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(passed => ensures passed == (run.end <= row)))]
            |run: &RowRun<T>| -> bool { run.end <= row }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost over = |run: RowRun<T>| run.end <= row; }
        #[cfg(verus_keep_ghost)]
        proof! {
            let runs = self.runs@;
            assert forall|a: int, b: int| 0 <= a < b < runs.len() && over(#[trigger] runs[b])
                implies over(#[trigger] runs[a]) by {
                assert(self.ends(a) <= self.ends(b));
            }
            assert(cut::descends(runs, over, 0, runs.len() as int));
        }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(over) }
        let out = cut::partition_point(self.runs.as_slice(), test);
        #[cfg(verus_keep_ghost)]
        proof! {
            let runs = self.runs@;
            let last = runs.len() - 1;
            if out > 0 { assert(over(runs[out - 1])); }
            if out < runs.len() {
                assert(!over(runs[out as int]));
                assert(self.ends(out as int) <= self.ends(last));
            }
        }
        out
    }

    /// The run that holds `row`, and the place of the row in it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out.0 <= self.size(), out.1 == row - self.starts(out.0 as int),
            row < self.total() ==> self.holds(out.0 as int, row as int),
    ))]
    pub fn place(&self, row: usize) -> (usize, usize) {
        let run = self.at(row);
        (run, row - self.start(run))
    }

    /// The places of the rows `start..end`, where they lie one after another. `place` gives the place of a run, which all its
    /// rows have. An empty run between the rows gives `None`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(placed): Ghost<PlacedOf<T>>
        requires
            self.well(),
            forall|item: &T| #[trigger] place.requires((item,)),
            forall|item: &T, said: usize| #[trigger] place.ensures((item,), said) ==> said == placed(*item),
        ensures out matches Some(places) ==> {
            &&& start < end <= self.total()
            &&& places.end == places.start + (end - start)
            &&& forall|run: int, row: int| start <= row < end && #[trigger] self.holds(run, row)
                ==> placed(self.items()[run]) == places.start + (row - start)
        },
    ))]
    pub fn stepping<F: Fn(&T) -> usize>(&self, start: usize, end: usize, place: F) -> Option<Range<usize>> {
        if start >= end || end > self.rows() { return None; }
        let first = self.at(start);
        let from = place(self.item(first));
        let mut row = start;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), start <= row <= end, end <= self.total(), first + (row - start) <= self.size(),
                forall|item: &T| #[trigger] place.requires((item,)),
                forall|item: &T, said: usize| #[trigger] place.ensures((item,), said) ==> said == placed(*item),
                forall|run: int, at: int| start <= at < row && #[trigger] self.holds(run, at)
                    ==> placed(self.items()[run]) == from + (at - start),
            decreases end - row,
        ))]
        while row < end {
            let count = self.count();
            let run = first + (row - start);
            if run >= count { return None; }
            if row < self.start(run) || self.end(run) <= row { return None; }
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.holds(run as int, row as int)); }
            let said = place(self.item(run));
            if said < from || said - from != row - start { return None; }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: int, at: int| start <= at < row + 1 && #[trigger] self.holds(other, at)
                    implies placed(self.items()[other]) == from + (at - start) by {
                    if at == row { one_run(*self, other, run as int, at); }
                }
            }
            row += 1;
        }
        match from.checked_add(end - start) {
            Some(to) => Some(from..to),
            None => None,
        }
    }

    /// Adds a run of `rows` rows. `false`, and no run, where the rows can no longer be counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(), out == (old(self).total() + rows <= usize::MAX),
            out ==> {
                &&& final(self).size() == old(self).size() + 1
                &&& final(self).items() == old(self).items().push(item)
                &&& final(self).total() == old(self).total() + rows
                &&& forall|run: int| 0 <= run < old(self).size() ==> #[trigger] final(self).ends(run) == old(self).ends(run)
            },
            !out ==> final(self).size() == old(self).size() && final(self).total() == old(self).total()
                && final(self).items() == old(self).items(),
    ))]
    pub fn push(&mut self, rows: usize, item: T) -> bool {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let Some(end) = self.rows().checked_add(rows) else { return false };
        self.runs.push(RowRun { end, item });
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.items() =~= before.items().push(item));
            assert forall|run: int| 0 <= run < before.size() implies #[trigger] self.ends(run) == before.ends(run) by {
                assert(self.runs@[run] == before.runs@[run]);
            }
            let last = before.size();
            assert(self.ends(last) == end);
            assert forall|a: int, b: int| 0 <= a <= b < self.size() implies #[trigger] self.ends(a) <= #[trigger] self.ends(b) by {
                if a < last {
                    if b < last { assert(before.ends(a) <= before.ends(b)); } else { assert(before.ends(a) <= before.ends(last - 1)); }
                }
            }
        }
        true
    }

    /// Makes the last run longer by `rows` rows. `false`, and no change, without a run or where the rows can no longer be
    /// counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(), out == (old(self).size() > 0 && old(self).total() + rows <= usize::MAX),
            final(self).size() == old(self).size(), final(self).items() == old(self).items(),
            final(self).total() == old(self).total() + if out { rows as int } else { 0 },
            forall|run: int| 0 <= run < old(self).size() - 1 ==> #[trigger] final(self).ends(run) == old(self).ends(run),
    ))]
    pub fn lengthen(&mut self, rows: usize) -> bool {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let Some(end) = self.rows().checked_add(rows) else { return false };
        let Some(last) = self.runs.pop() else { return false };
        self.runs.push(RowRun { end, item: last.item });
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = before.size() - 1;
            assert(self.items() =~= before.items());
            assert forall|run: int| 0 <= run < at implies #[trigger] self.ends(run) == before.ends(run) by {
                assert(self.runs@[run] == before.runs@[run]);
            }
            assert(self.ends(at) == end);
            assert forall|a: int, b: int| 0 <= a <= b < self.size() implies #[trigger] self.ends(a) <= #[trigger] self.ends(b) by {
                assert(before.ends(a) <= before.ends(b));
            }
        }
        true
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl<T> RowRuns<T> {
    /// The memory of one run.
    pub const RUN_BYTES: usize = size_of::<RowRun<T>>();

    pub fn full_capacity(&self) -> Option<usize> { filled_runs(self.count(), self.runs.capacity()) }

    /// Ask the allocator for enough space to hold `runs` runs in all.
    pub fn reserve_to(&mut self, runs: usize) { self.runs.reserve_exact(additional_runs(self.runs.len(), runs)); }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn growth_starts_at_capacity_and_only_requests_missing_runs() {
        assert_eq!(filled_runs(0, 0), Some(0));
        assert_eq!(filled_runs(3, 4), None);
        assert_eq!(filled_runs(4, 4), Some(4));
        assert_eq!(additional_runs(7, 4), 0);
        assert_eq!(additional_runs(7, 7), 0);
        assert_eq!(additional_runs(7, 16), 9);
        assert_eq!(additional_runs(1, usize::MAX), usize::MAX - 1);
        let mut runs = RowRuns::new();
        assert_eq!(runs.full_capacity(), Some(0));
        runs.reserve_to(2);
        assert!(runs.push(3, 1));
        assert_eq!(runs.full_capacity(), None);
        runs.reserve_to(0);
        assert_eq!((runs.count(), runs.rows()), (1, 3));
    }

    #[test]
    fn reserved_slots_do_not_shift_the_first_row() {
        let mut runs = RowRuns::with_capacity(3);
        assert_eq!((runs.count(), runs.rows(), runs.full_capacity()), (0, 0, None));
        assert!(runs.push(2, 'a'));
        assert_eq!(runs.place(0), (0, 0));
        assert_eq!(runs.place(1), (0, 1));
    }

    #[test]
    fn a_row_is_placed_in_the_run_that_holds_it() {
        let mut runs = RowRuns::new();
        assert_eq!((runs.count(), runs.rows(), runs.at(0)), (0, 0, 0));
        assert!(!runs.lengthen(1));
        for (rows, item) in [(0, 'a'), (2, 'b'), (0, 'c'), (1, 'd')] { assert!(runs.push(rows, item)); }
        assert!(runs.lengthen(2));
        let placed: Vec<_> = (0..runs.rows()).map(|row| {
            let (run, place) = runs.place(row);
            (*runs.item(run), place)
        }).collect();
        assert_eq!(placed, [('b', 0), ('b', 1), ('d', 0), ('d', 1), ('d', 2)]);
        assert_eq!((runs.at(5), runs.length(2), runs.start(3), runs.end(3)), (4, 0, 2, 5));
        assert!(runs.reaches(1, 2) && !runs.reaches(1, 3) && !runs.reaches(4, 0));
    }

    #[test]
    fn rows_step_only_where_each_has_a_run_of_its_own() {
        let runs = |lengths: &[(usize, usize)]| {
            let mut runs = RowRuns::new();
            for &(rows, outer) in lengths { assert!(runs.push(rows, outer)); }
            runs
        };
        let outer = |outer: &usize| *outer;
        assert_eq!(runs(&[(1, 4), (1, 5), (1, 6)]).stepping(1, 3, outer), Some(5..7));
        assert_eq!(runs(&[(2, 0), (0, 1), (1, 2)]).stepping(0, 3, outer), None, "the rows are 0, 0 and 2");
        assert_eq!(runs(&[(1, 0), (1, 2)]).stepping(0, 2, outer), None);
        assert_eq!(runs(&[(3, 7)]).stepping(1, 2, outer), Some(7..8));
        assert_eq!(runs(&[(0, 9), (1, 4), (1, 5), (0, 9)]).stepping(0, 2, outer), Some(4..6), "an empty run at an end is no row");
        assert_eq!(runs(&[(1, 0), (0, 1), (1, 1)]).stepping(0, 2, outer), None, "a copy is taken, though the places step");
        assert_eq!(runs(&[(1, 0)]).stepping(0, 2, outer), None);
        assert_eq!(runs(&[(1, 0)]).stepping(1, 1, outer), None);
    }

    #[test]
    fn the_part_of_a_run_holds_its_rows_in_the_range() {
        let mut runs = RowRuns::new();
        for rows in [2, 0, 3] { assert!(runs.push(rows, ())); }
        for start in 0..=6 {
            for end in start..=6 {
                for run in 0..runs.count() {
                    let (from, to) = runs.part(run, start, end);
                    let places: Vec<_> = (runs.start(run)..runs.end(run)).filter(|row| (start..end).contains(row))
                        .map(|row| row - runs.start(run)).collect();
                    assert!(from <= to && to <= runs.length(run));
                    assert_eq!((from..to).collect::<Vec<_>>(), places);
                }
            }
        }
    }

    #[test]
    fn rows_past_the_largest_count_are_refused() {
        let mut runs = RowRuns::new();
        assert!(runs.push(usize::MAX, ()));
        assert!(!runs.push(1, ()) && !runs.lengthen(1));
        assert_eq!((runs.count(), runs.rows()), (1, usize::MAX));
    }
}
