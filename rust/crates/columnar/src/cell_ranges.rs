//! Cells that a copy takes from its sources, kept as ranges.
//!
//! Every range has at least one cell, and a range that reads on where the last one ends joins it. The cells are the ones that
//! were added, in their order.
//!
//! `verification/verus/cell_ranges` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum CellRange {
    Source { source: usize, start: usize, end: usize },
    Nulls(usize),
}

pub(crate) struct CellRanges {
    spans: Vec<CellRange>,
    len: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The cells of a range: a source and a row of it, or none for a null.
pub(crate) open spec fn cells_of(range: CellRange) -> Seq<Option<(int, int)>> {
    match range {
        CellRange::Source { source, start, end } =>
            Seq::new((end - start) as nat, |at: int| Some((source as int, start + at))),
        CellRange::Nulls(count) => Seq::new(count as nat, |at: int| None),
    }
}

/// A range ends behind its start.
pub(crate) open spec fn some_cells(range: CellRange) -> bool {
    match range {
        CellRange::Source { start, end, .. } => start < end,
        CellRange::Nulls(count) => count > 0,
    }
}

#[verifier::opaque]
pub(crate) open spec fn gathered(ranges: Seq<CellRange>) -> Seq<Option<(int, int)>>
    decreases ranges.len(),
{
    if ranges.len() == 0 { Seq::empty() } else { gathered(ranges.drop_last()) + cells_of(ranges.last()) }
}

proof fn one_more(ranges: Seq<CellRange>, range: CellRange)
    ensures gathered(ranges.push(range)) == gathered(ranges) + cells_of(range),
{
    reveal(gathered);
    assert(ranges.push(range).drop_last() =~= ranges);
}

impl CellRanges {
    pub(crate) closed spec fn ranges(self) -> Seq<CellRange> { self.spans@ }

    pub(crate) open spec fn cells(self) -> Seq<Option<(int, int)>> { gathered(self.ranges()) }

    pub(crate) closed spec fn well(self) -> bool {
        &&& self.len == self.cells().len()
        &&& forall|at: int| 0 <= at < self.spans@.len() ==> some_cells(#[trigger] self.spans@[at])
    }
}

}

/// The one range that has the cells of `last` and then those of `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires some_cells(last), some_cells(next), cells_of(last).len() + cells_of(next).len() <= usize::MAX,
    ensures out matches Some(one) ==> some_cells(one) && cells_of(one) == cells_of(last) + cells_of(next),
))]
fn joined(last: CellRange, next: CellRange) -> Option<CellRange> {
    match (last, next) {
        (CellRange::Source { source, start, end }, CellRange::Source { source: other, start: from, end: to }) => {
            if source != other || end != from { return None; }
            let one = CellRange::Source { source, start, end: to };
            #[cfg(verus_keep_ghost)]
            proof! { assert(cells_of(one) =~= cells_of(last) + cells_of(next)); }
            Some(one)
        }
        (CellRange::Nulls(count), CellRange::Nulls(more)) => {
            let one = CellRange::Nulls(count + more);
            #[cfg(verus_keep_ghost)]
            proof! { assert(cells_of(one) =~= cells_of(last) + cells_of(next)); }
            Some(one)
        }
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellRanges {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.cells().len() == 0))]
    pub(crate) fn new() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { assert(gathered(Seq::empty()) == Seq::empty()) by { reveal(gathered); } }
        Self { spans: Vec::new(), len: 0 }
    }

    /// How many cells there are.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.cells().len()))]
    pub(crate) fn len(&self) -> usize { self.len }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.ranges()))]
    pub(crate) fn spans(&self) -> &[CellRange] { self.spans.as_slice() }

    /// Adds the cells of `range`. `false`, and no change, where it ends before its start or the cells can no longer be
    /// counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out ==> final(self).cells() == old(self).cells() + cells_of(range),
            !out ==> *final(self) == *old(self),
            range is Nulls && old(self).cells().len() + cells_of(range).len() <= usize::MAX ==> out,
            (range matches CellRange::Source { start, end, .. } && start <= end
                && old(self).cells().len() + (end - start) <= usize::MAX) ==> out,
    ))]
    pub(crate) fn push(&mut self, range: CellRange) -> bool {
        let count = match range {
            CellRange::Source { start, end, .. } => {
                if end < start { return false; }
                end - start
            }
            CellRange::Nulls(count) => count,
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(cells_of(range).len() == count); }
        if count == 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.cells() + cells_of(range) =~= self.cells()); }
            return true;
        }
        if count > usize::MAX - self.len { return false; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        self.len = self.len + count;
        match self.spans.pop() {
            Some(last) => {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost rest = self.spans@; }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(before.spans@ =~= rest.push(last));
                    assert(some_cells(before.spans@[rest.len() as int]));
                    assert forall|at: int| 0 <= at < rest.len() implies some_cells(#[trigger] rest[at]) by {
                        assert(before.spans@[at] == rest[at]);
                    }
                    one_more(rest, last);
                }
                match joined(last, range) {
                    Some(one) => {
                        self.spans.push(one);
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            one_more(rest, one);
                            assert(self.cells() =~= before.cells() + cells_of(range));
                        }
                    }
                    None => {
                        self.spans.push(last);
                        self.spans.push(range);
                        #[cfg(verus_keep_ghost)]
                        proof! { one_more(rest.push(last), range); }
                    }
                }
            }
            None => {
                self.spans.push(range);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(before.spans@ =~= Seq::empty());
                    one_more(before.spans@, range);
                }
            }
        }
        true
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn ranges_join_where_they_read_on() {
        let source = |source, start, end| CellRange::Source { source, start, end };
        let mut ranges = CellRanges::new();
        for range in [source(0, 1, 3), source(0, 3, 4), source(1, 4, 5), CellRange::Nulls(0), source(1, 6, 7), CellRange::Nulls(2), CellRange::Nulls(1)] {
            assert!(ranges.push(range));
        }
        assert!(!ranges.push(source(0, 2, 1)) && !ranges.push(CellRange::Nulls(usize::MAX)));
        assert_eq!(ranges.len(), 8);
        let spans: Vec<_> = ranges.spans().iter().map(|&range| match range {
            CellRange::Source { source, start, end } => Some((source, start, end)),
            CellRange::Nulls(count) => { assert_eq!(count, 3); None }
        }).collect();
        assert_eq!(spans, [Some((0, 1, 4)), Some((1, 4, 5)), Some((1, 6, 7)), None]);
    }
}
