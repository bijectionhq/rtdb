//! What each output row of an unnest reads: its parent, the list element, and the place in the list.
//!
//! The rows lie in runs. All rows of a run have one parent, and take elements and places that follow one another, so a run
//! keeps only the first ones. Adding rows, joining them to the run before and taking a part of a run all say what each row
//! reads afterwards.
//!
//! `verification/verus/unnest_runs` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use crate::row_runs::RowRuns;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the first row of a run reads.
#[derive(Clone, Copy)]
pub struct UnnestPiece {
    pub parent: usize,
    /// The page of the element and its row there, or none for a parent without elements.
    pub child: Option<(usize, usize)>,
    pub ordinal_start: usize,
}

pub struct UnnestRuns {
    groups: RowRuns<UnnestPiece>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A row's parent, its element and its place in the list.
pub type UnnestRow = (int, Option<(int, int)>, int);

impl UnnestPiece {
    /// What the row reads that is `place` rows behind the first.
    pub open spec fn at(self, place: int) -> UnnestRow {
        let child = match self.child {
            Some((source, first)) => Some((source as int, first + place)),
            None => None,
        };
        (self.parent as int, child, self.ordinal_start + place)
    }

    /// The numbers of `count` rows can be written.
    pub open spec fn has_room(self, count: int) -> bool {
        &&& self.ordinal_start + count <= usize::MAX
        &&& (self.child matches Some((_, first)) ==> first + count <= usize::MAX)
    }
}

impl UnnestRuns {
    pub closed spec fn size(self) -> int { self.groups.size() }

    pub closed spec fn total(self) -> int { self.groups.total() }

    pub closed spec fn starts(self, run: int) -> int { self.groups.starts(run) }

    /// The row past the last one of `run`.
    pub closed spec fn ends(self, run: int) -> int { self.groups.ends(run) }

    pub closed spec fn holds(self, run: int, row: int) -> bool { self.groups.holds(run, row) }

    /// What `row` of `run` reads.
    pub closed spec fn reads(self, run: int, row: int) -> UnnestRow {
        self.groups.items()[run].at(row - self.groups.starts(run))
    }

    pub closed spec fn well(self) -> bool {
        &&& self.groups.well()
        &&& self.groups.items().len() == self.groups.size()
        &&& forall|run: int| 0 <= run < self.groups.size() ==>
            (#[trigger] self.groups.items()[run]).has_room(self.groups.ends(run) - self.groups.starts(run))
    }

    /// The last run can have no rows and still record a parent.
    pub closed spec fn tail(self) -> Option<UnnestPiece> {
        if self.size() == 0 { None } else { Some(self.groups.items()[self.size() - 1]) }
    }

    /// `piece` reads on where the last run ends.
    pub closed spec fn continues(self, piece: UnnestPiece) -> bool {
        let last = self.groups.size() - 1;
        &&& last >= 0
        &&& self.groups.items()[last].child is Some
        &&& self.groups.items()[last].at(self.groups.ends(last) - self.groups.starts(last)) == piece.at(0)
    }

    /// `later` has the rows of `self`, which read what they read, and then `count` rows that read as `piece`.
    pub open spec fn grows(self, later: Self, count: int, piece: UnnestPiece) -> bool {
        &&& later.total() == self.total() + count
        &&& forall|run: int, row: int| #[trigger] self.holds(run, row) ==>
            later.holds(run, row) && later.reads(run, row) == self.reads(run, row)
        &&& forall|run: int, row: int| self.total() <= row && #[trigger] later.holds(run, row) ==>
            later.reads(run, row) == piece.at(row - self.total())
    }

    /// The rows of `run` among `start..end` are `count` rows from its place `first` on, and read as `piece`.
    pub open spec fn cuts(self, run: int, start: int, end: int, first: int, count: int, piece: UnnestPiece) -> bool {
        forall|row: int| #[trigger] self.holds(run, row) ==> {
            let place = row - self.starts(run) - first;
            &&& (start <= row < end) == (0 <= place < count)
            &&& start <= row < end ==> self.reads(run, row) == piece.at(place)
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl UnnestPiece {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has_room(count as int)))]
    fn fits(&self, count: usize) -> bool {
        count <= usize::MAX - self.ordinal_start
            && match self.child {
                Some((_, first)) => count <= usize::MAX - first,
                None => true,
            }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl UnnestRuns {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.size() == 0, out.total() == 0, out.tail() is None))]
    pub fn new() -> Self { Self { groups: RowRuns::new() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.size()))]
    pub fn count(&self) -> usize { self.groups.count() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.total()))]
    pub fn rows(&self) -> usize { self.groups.rows() }

    /// The parent from which the unmatched suffix continues, including a final empty run.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tail()))]
    pub fn last(&self) -> Option<UnnestPiece> {
        let count = self.groups.count();
        if count == 0 { None } else { Some(*self.groups.item(count - 1)) }
    }

    /// The row past the last one of `run`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires run < self.size(), ensures out == self.ends(run as int),
    ))]
    pub fn end(&self, run: usize) -> usize { self.groups.end(run) }

    /// The run of `row`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            row < self.total() ==> self.holds(out as int, row as int),
            row >= self.total() ==> out == self.size(),
    ))]
    pub fn at(&self, row: usize) -> usize { self.groups.at(row) }

    /// What `row` of the page reads.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), row < self.total(),
        ensures forall|run: int| #[trigger] self.holds(run, row as int) ==> self.reads(run, row as int) == out.at(0),
    ))]
    pub fn read(&self, row: usize) -> UnnestPiece {
        let (run, place) = self.groups.place(row);
        let first = *self.groups.item(run);
        let child = match first.child { Some((source, from)) => Some((source, from + place)), None => None };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.groups.items()[run as int].has_room(self.groups.ends(run as int) - self.groups.starts(run as int)));
            assert forall|other: int| #[trigger] self.holds(other, row as int) implies other == run by {
                let groups = self.groups;
                if other < run { assert(groups.ends(other) <= groups.ends(run - 1)); }
                if run < other { assert(groups.ends(run as int) <= groups.ends(other - 1)); }
            }
        }
        UnnestPiece { parent: first.parent, child, ordinal_start: first.ordinal_start + place }
    }

    /// The part of `run` among the rows `start..end`: what its first row reads, and how many rows it has.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), run < self.size(), start <= end,
        ensures
            out.0.has_room(out.1 as int),
            exists|first: int| #[trigger] self.cuts(run as int, start as int, end as int, first, out.1 as int, out.0),
    ))]
    pub fn cut(&self, run: usize, start: usize, end: usize) -> (UnnestPiece, usize) {
        let (first, past) = self.groups.part(run, start, end);
        let whole = *self.groups.item(run);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.groups.items()[run as int].has_room(self.groups.ends(run as int) - self.groups.starts(run as int)));
        }
        let child = match whole.child { Some((source, from)) => Some((source, from + first)), None => None };
        let piece = UnnestPiece { parent: whole.parent, child, ordinal_start: whole.ordinal_start + first };
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.cuts(run as int, start as int, end as int, first as int, past - first, piece)); }
        (piece, past - first)
    }

    /// Adds a run of `count` rows that read as `piece`. `false`, and no change, where a number no longer fits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out == (piece.has_room(count as int) && old(self).total() + count <= usize::MAX),
            out ==> old(self).grows(*final(self), count as int, piece),
            out ==> final(self).tail() == Some(piece),
            !out ==> *final(self) == *old(self),
    ))]
    pub fn push(&mut self, count: usize, piece: UnnestPiece) -> bool {
        if !piece.fits(count) || count > usize::MAX - self.groups.rows() { return false; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let added = self.groups.push(count, piece);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (old, new) = (before.groups, self.groups);
            let last = old.size();
            assert forall|run: int| 0 <= run <= last implies #[trigger] new.starts(run) == old.starts(run) by {
                if run > 0 { assert(new.ends(run - 1) == old.ends(run - 1)); }
            }
            assert(new.starts(last + 1) == new.ends(last));
            assert forall|run: int| 0 <= run < new.size() implies
                (#[trigger] new.items()[run]).has_room(new.ends(run) - new.starts(run)) by {
                if run < last {
                    assert(new.items()[run] == old.items()[run]);
                    assert(new.ends(run) == old.ends(run) && new.starts(run) == old.starts(run));
                } else {
                    assert(new.starts(last) == old.starts(last));
                }
            }
            assert forall|run: int, row: int| #[trigger] before.holds(run, row) implies
                self.holds(run, row) && self.reads(run, row) == before.reads(run, row) by {
                assert(new.ends(run) == old.ends(run) && new.starts(run) == old.starts(run));
                assert(new.items()[run] == old.items()[run]);
            }
            assert forall|run: int, row: int| before.total() <= row && #[trigger] self.holds(run, row) implies
                self.reads(run, row) == piece.at(row - before.total()) by {
                if run < last { assert(new.ends(run) == old.ends(run) && old.ends(run) <= old.ends(last - 1)); }
                assert(run == last && new.starts(last) == old.starts(last));
            }
        }
        added
    }

    /// Whether `piece` reads on where the last run ends, so that its rows can join that run.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.continues(piece)))]
    pub fn goes_on(&self, piece: UnnestPiece) -> bool {
        let count = self.groups.count();
        let Some(last) = self.last() else { return false };
        let length = self.groups.length(count - 1);
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = count - 1;
            assert(self.groups.items()[at].has_room(self.groups.ends(at) - self.groups.starts(at)));
        }
        match (last.child, piece.child) {
            (Some((source, first)), Some((next, start))) => {
                last.parent == piece.parent && source == next && first + length == start
                    && last.ordinal_start + length == piece.ordinal_start
            }
            _ => false,
        }
    }

    /// Adds `count` rows that read as `piece` to the last run. `false`, and no change, where a number no longer fits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(), old(self).continues(piece),
        ensures
            final(self).well(),
            out == (piece.has_room(count as int) && old(self).total() + count <= usize::MAX),
            out ==> old(self).grows(*final(self), count as int, piece),
            final(self).tail() == old(self).tail(),
            !out ==> *final(self) == *old(self),
    ))]
    pub fn lengthen(&mut self, count: usize, piece: UnnestPiece) -> bool {
        if !piece.fits(count) || count > usize::MAX - self.groups.rows() { return false; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let added = self.groups.lengthen(count);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (old, new) = (before.groups, self.groups);
            let last = old.size() - 1;
            assert(old.starts(last + 1) == old.ends(last) && new.starts(last + 1) == new.ends(last));
            assert forall|run: int| 0 <= run <= last implies #[trigger] new.starts(run) == old.starts(run) by {
                if run > 0 { assert(new.ends(run - 1) == old.ends(run - 1)); }
            }
            assert(old.items()[last].at(old.ends(last) - old.starts(last)) == piece.at(0));
            assert forall|run: int| 0 <= run < new.size() implies
                (#[trigger] new.items()[run]).has_room(new.ends(run) - new.starts(run)) by {
                assert(old.items()[run].has_room(old.ends(run) - old.starts(run)));
                assert(new.starts(run) == old.starts(run));
                if run < last { assert(new.ends(run) == old.ends(run)); }
            }
            assert forall|run: int, row: int| #[trigger] before.holds(run, row) implies
                self.holds(run, row) && self.reads(run, row) == before.reads(run, row) by {
                assert(new.starts(run) == old.starts(run));
                if run < last { assert(new.ends(run) == old.ends(run)); }
            }
            assert forall|run: int, row: int| before.total() <= row && #[trigger] self.holds(run, row) implies
                self.reads(run, row) == piece.at(row - before.total()) by {
                if run < last { assert(new.ends(run) == old.ends(run) && old.ends(run) <= old.ends(last)); }
                assert(run == last && new.starts(last) == old.starts(last));
            }
        }
        added
    }

    /// The one slice of a page that the elements of the rows `start..end` are, one after another.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out matches Some((source, elements)) ==> {
            &&& start < end <= self.total()
            &&& elements.end == elements.start + (end - start)
            &&& forall|run: int, row: int| start <= row < end && #[trigger] self.holds(run, row) ==>
                self.reads(run, row).1 == Some((source as int, elements.start + (row - start)))
        },
    ))]
    pub fn elements(&self, start: usize, end: usize) -> Option<(usize, Range<usize>)> {
        if start >= end || end > self.groups.rows() { return None; }
        let (first, place) = self.groups.place(start);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.groups.items()[first as int].has_room(
                self.groups.ends(first as int) - self.groups.starts(first as int)));
        }
        let Some((source, opening)) = self.groups.item(first).child else { return None };
        let from = opening + place;
        let count = self.groups.count();
        let mut run = first + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int, row: int| other < run && start <= row < end && #[trigger] self.holds(other, row)
                implies self.reads(other, row).1 == Some((source as int, from + (row - start))) by {
                if other < first { assert(self.groups.ends(other) <= self.groups.ends(first - 1)); }
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), count == self.size(), first < run <= count, start < end <= self.total(),
                self.holds(first as int, start as int),
                forall|other: int, row: int| other < run && start <= row < end && #[trigger] self.holds(other, row)
                    ==> self.reads(other, row).1 == Some((source as int, from + (row - start))),
            decreases count - run,
        ))]
        while run < count && self.groups.start(run) < end {
            let opens = self.groups.start(run);
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.groups.ends(first as int) <= self.groups.ends(run - 1)); }
            match self.groups.item(run).child {
                Some((next, element)) => {
                    if next != source || element < from || element - from != opens - start { return None; }
                }
                None => return None,
            }
            run += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int, row: int| start <= row < end && #[trigger] self.holds(other, row) implies other < run by {
                if run <= other && run < count {
                    if run < other { assert(self.groups.ends(run - 1) <= self.groups.ends(other - 1)); }
                }
            }
        }
        match from.checked_add(end - start) {
            Some(to) => Some((source, from..to)),
            None => None,
        }
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl UnnestRuns {
    /// The memory of one run.
    pub const RUN_BYTES: usize = RowRuns::<UnnestPiece>::RUN_BYTES;

    pub fn full_capacity(&self) -> Option<usize> { self.groups.full_capacity() }

    /// Ask the allocator for enough space to hold `runs` runs in all.
    pub fn reserve_to(&mut self, runs: usize) { self.groups.reserve_to(runs); }

    /// Each run in order: what its first row reads, and how many rows it has.
    pub fn runs(&self) -> impl Iterator<Item = (UnnestPiece, usize)> + '_ {
        (0..self.groups.count()).map(|run| (*self.groups.item(run), self.groups.length(run)))
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn piece(parent: usize, child: Option<(usize, usize)>, ordinal_start: usize) -> UnnestPiece {
        UnnestPiece { parent, child, ordinal_start }
    }

    fn read(runs: &UnnestRuns) -> Vec<(usize, Option<(usize, usize)>, usize)> {
        (0..runs.rows()).map(|row| runs.read(row)).map(|row| (row.parent, row.child, row.ordinal_start)).collect()
    }

    #[test]
    fn the_last_parent_includes_empty_runs_and_survives_extension_or_refusal() {
        let mut runs = UnnestRuns::new();
        assert!(runs.last().is_none());
        assert!(runs.push(2, piece(4, None, 0)));
        let tail = piece(9, Some((3, 5)), 7);
        assert!(runs.push(0, tail));
        assert_eq!(runs.last().unwrap().parent, 9);
        assert!(runs.lengthen(1, tail));
        assert!(!runs.push(1, piece(10, None, usize::MAX)));
        let last = runs.last().unwrap();
        assert_eq!((last.parent, last.child, last.ordinal_start), (9, Some((3, 5)), 7));
    }

    #[test]
    fn rows_join_a_run_only_where_they_read_on() {
        let mut runs = UnnestRuns::new();
        assert!(!runs.goes_on(piece(0, Some((1, 0)), 0)));
        assert!(runs.push(2, piece(4, Some((1, 5)), 0)));
        for other in [piece(5, Some((1, 7)), 2), piece(4, Some((2, 7)), 2), piece(4, Some((1, 8)), 2), piece(4, Some((1, 7)), 3), piece(4, None, 2)] {
            assert!(!runs.goes_on(other));
        }
        let next = piece(4, Some((1, 7)), 2);
        assert!(runs.goes_on(next) && runs.lengthen(1, next));
        assert!(runs.push(1, piece(5, None, 0)));
        assert_eq!(runs.count(), 2);
        assert_eq!(read(&runs), [(4, Some((1, 5)), 0), (4, Some((1, 6)), 1), (4, Some((1, 7)), 2), (5, None, 0)]);
        assert_eq!(runs.elements(0, 3), Some((1, 5..8)));
        assert_eq!(runs.elements(1, 4), None);
        let (cut, count) = runs.cut(0, 1, 9);
        assert_eq!((cut.parent, cut.child, cut.ordinal_start, count), (4, Some((1, 6)), 1, 2));
        assert!(!runs.push(1, piece(6, Some((1, usize::MAX)), 0)));
        assert_eq!(runs.rows(), 4);
    }

    #[test]
    fn elements_of_several_parents_are_one_slice_where_they_follow() {
        let mut runs = UnnestRuns::new();
        for (count, piece) in [(2, piece(0, Some((1, 0)), 0)), (0, piece(1, Some((1, 2)), 0)), (3, piece(2, Some((1, 2)), 0)), (1, piece(3, Some((1, 9)), 0))] {
            assert!(runs.push(count, piece));
        }
        assert_eq!(runs.elements(0, 5), Some((1, 0..5)));
        assert_eq!(runs.elements(3, 6), None);
        assert_eq!(runs.elements(2, 2), None);
    }
}
