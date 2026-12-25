//! The probe row that each output row of a join comes from.
//!
//! A join writes the matches of one probe row after those of the row before it. So the output rows of a probe row are one
//! run, and the runs are in the order of the probe rows. The rows before the first one that matched not exactly once are
//! their own probe rows, and take no memory. Verus area `probe_rows` proves that a view of the output reads the probe row
//! that wrote each of its rows.

#![allow(unexpected_cfgs)]

use crate::row_runs::RowRuns;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct ProbeRows {
    /// The output rows that are their own probe rows.
    identity: usize,
    /// The probe rows of the output rows after them.
    runs: RowRuns<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No run is empty.
pub open spec fn filled(runs: RowRuns<usize>) -> bool {
    forall|run: int| 0 <= run < runs.size() ==> runs.starts(run) < #[trigger] runs.ends(run)
}

/// The run that holds `tail`.
pub open spec fn run_of(runs: RowRuns<usize>, tail: int) -> int { choose|run: int| runs.holds(run, tail) }

proof fn named(runs: RowRuns<usize>, tail: int, run: int)
    requires runs.well(), runs.holds(run, tail),
    ensures run_of(runs, tail) == run,
{
    let chosen = run_of(runs, tail);
    assert(runs.holds(chosen, tail));
    if chosen < run { assert(runs.ends(chosen) <= runs.ends(run - 1)); }
    if run < chosen { assert(runs.ends(run) <= runs.ends(chosen - 1)); }
}

proof fn found(runs: RowRuns<usize>, tail: int, before: int)
    requires 0 < before <= runs.size(), 0 <= tail < runs.starts(before),
    ensures runs.holds(run_of(runs, tail), tail),
    decreases before,
{
    if runs.starts(before - 1) <= tail {
        assert(runs.holds(before - 1, tail));
    } else {
        found(runs, tail, before - 1);
    }
}

proof fn ends_apart(runs: RowRuns<usize>, a: int, b: int)
    requires filled(runs), 0 <= a <= b < runs.size(),
    ensures b - a <= runs.ends(b) - runs.ends(a),
    decreases b - a,
{
    if a < b {
        ends_apart(runs, a, b - 1);
        assert(runs.starts(b) < runs.ends(b));
    }
}

/// A run lies no earlier than its number.
proof fn run_within(runs: RowRuns<usize>, run: int, tail: int)
    requires filled(runs), runs.holds(run, tail),
    ensures run <= tail,
{
    if run > 0 {
        ends_apart(runs, 0, run - 1);
        assert(runs.starts(0) < runs.ends(0));
    }
}

proof fn items_apart(items: Seq<usize>, a: int, b: int)
    requires
        forall|a: int, b: int| 0 <= a < b < items.len() ==> #[trigger] items[a] < #[trigger] items[b],
        0 <= a <= b < items.len(),
    ensures b - a <= items[b] - items[a],
    decreases b - a,
{
    if a < b {
        items_apart(items, a, b - 1);
        assert(items[b - 1] < items[b]);
    }
}

impl ProbeRows {
    pub closed spec fn well(self) -> bool {
        &&& self.runs.well()
        &&& filled(self.runs)
        &&& self.runs.items().len() == self.runs.size()
        &&& self.identity + self.runs.total() <= usize::MAX
        &&& forall|run: int| 0 <= run < self.runs.size() ==> self.identity <= #[trigger] self.runs.items()[run]
        &&& forall|a: int, b: int| 0 <= a < b < self.runs.items().len()
            ==> #[trigger] self.runs.items()[a] < #[trigger] self.runs.items()[b]
    }

    /// The output rows.
    pub closed spec fn total(self) -> int { self.identity + self.runs.total() }

    /// The probe row that wrote `output`.
    pub closed spec fn row(self, output: int) -> int {
        if output < self.identity { output } else { self.runs.items()[run_of(self.runs, output - self.identity)] as int }
    }

    /// `row` is after every probe row that wrote an output row.
    pub closed spec fn takes(self, row: int) -> bool {
        &&& self.identity <= row
        &&& forall|run: int| 0 <= run < self.runs.size() ==> #[trigger] self.runs.items()[run] < row
    }

    /// The rows of `before`, and then rows that `row` wrote.
    pub open spec fn extends(self, before: Self, row: int) -> bool {
        forall|output: int| 0 <= output < self.total()
            ==> #[trigger] self.row(output) == if output < before.total() { before.row(output) } else { row }
    }

    /// The place of the probe row of `output` among those that wrote a row.
    spec fn place(self, output: int) -> int {
        if output < self.identity { output } else { self.identity + run_of(self.runs, output - self.identity) }
    }

    /// `run` holds the first row from `start` on that the identity does not, if there is one before `end`.
    pub closed spec fn stands(self, run: int, start: int, end: int) -> bool {
        start < end && self.identity < end
            ==> self.runs.holds(run, if start < self.identity { 0 } else { start - self.identity })
    }

    proof fn held(self, output: int)
        requires self.well(), self.identity <= output < self.total(),
        ensures
            self.runs.holds(run_of(self.runs, output - self.identity), output - self.identity),
            run_of(self.runs, output - self.identity) <= output - self.identity,
    {
        let tail = output - self.identity;
        found(self.runs, tail, self.runs.size());
        run_within(self.runs, run_of(self.runs, tail), tail);
    }

    /// From one output row to a later one, no more probe rows pass than output rows, and no fewer than places.
    proof fn steps(self, a: int, b: int)
        requires self.well(), 0 <= a <= b < self.total(),
        ensures
            0 <= self.place(b) - self.place(a) <= b - a,
            self.place(b) - self.place(a) <= self.row(b) - self.row(a),
    {
        if self.identity <= b {
            let runs = self.runs;
            let tail = b - self.identity;
            let last = run_of(runs, tail);
            self.held(b);
            if a < self.identity {
                items_apart(runs.items(), 0, last);
                assert(self.identity <= runs.items()[0]);
            } else {
                let first = run_of(runs, a - self.identity);
                self.held(a);
                if last < first { assert(runs.ends(last) <= runs.ends(first - 1)); }
                if first < last { ends_apart(runs, first, last - 1); }
                items_apart(runs.items(), first, last);
            }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ProbeRows {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.well(), out.total() == 0, forall|row: int| 0 <= row ==> #[trigger] out.takes(row),
    ))]
    pub fn new() -> Self { Self { identity: 0, runs: RowRuns::new() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.total()))]
    pub fn rows(&self) -> usize { self.identity + self.runs.rows() }

    /// Ends the output rows of the probe row `row` at `end`. A count of rows is still to add, by `push`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(), old(self).takes(row as int), old(self).total() <= end,
        ensures
            final(self).well(),
            out is None ==> {
                &&& final(self).total() == end
                &&& final(self).extends(*old(self), row as int)
                &&& forall|later: int| row < later ==> #[trigger] final(self).takes(later)
            },
            out matches Some(count) ==> {
                &&& *final(self) == *old(self)
                &&& 0 < count
                &&& count == end - old(self).total()
            },
    ))]
    pub fn end_row(&mut self, row: usize, end: usize) -> Option<usize> {
        let count = end - self.rows();
        if count == 0 { return None; }
        if self.runs.count() == 0 && row == self.identity && count == 1 {
            self.identity = end;
            return None;
        }
        Some(count)
    }

    /// Adds `count` output rows of the probe row `row`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(), old(self).takes(row as int), 0 < count, old(self).total() + count <= usize::MAX,
        ensures
            out, final(self).well(), final(self).total() == old(self).total() + count,
            final(self).extends(*old(self), row as int),
            forall|later: int| row < later ==> #[trigger] final(self).takes(later),
    ))]
    pub fn push(&mut self, row: usize, count: usize) -> bool {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let added = self.runs.push(count, row);
        #[cfg(verus_keep_ghost)]
        proof! {
            let last = before.runs.size();
            assert forall|run: int| 0 <= run < last implies
                self.runs.ends(run) == before.runs.ends(run) && #[trigger] self.runs.starts(run) == before.runs.starts(run) by {
                if run > 0 { assert(self.runs.ends(run - 1) == before.runs.ends(run - 1)); }
            }
            assert(self.runs.starts(last) == before.runs.total()) by {
                if last > 0 { assert(self.runs.ends(last - 1) == before.runs.ends(last - 1)); }
            }
            assert(self.runs.ends(last) == self.runs.total());
            assert forall|run: int| 0 <= run < self.runs.size() implies self.runs.starts(run) < #[trigger] self.runs.ends(run) by {
                if run < last {
                    assert(self.runs.starts(run) == before.runs.starts(run));
                    assert(before.runs.starts(run) < before.runs.ends(run));
                }
            }
            assert forall|output: int| 0 <= output < self.total() implies
                #[trigger] self.row(output) == if output < before.total() { before.row(output) } else { row as int } by {
                if output >= self.identity {
                    let tail = output - self.identity;
                    if output < before.total() {
                        before.held(output);
                        let run = run_of(before.runs, tail);
                        assert(self.runs.starts(run) == before.runs.starts(run));
                        assert(self.runs.holds(run, tail));
                        named(self.runs, tail, run);
                    } else {
                        assert(self.runs.holds(last, tail));
                        named(self.runs, tail, last);
                    }
                }
            }
        }
        added
    }

    /// The run that holds the output row `tail` after the identity.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), tail < self.runs.total(),
        ensures self.runs.holds(out as int, tail as int),
    ))]
    fn run_at(&self, tail: usize) -> usize {
        // As many rows as runs: each run has one row, and needs no search.
        if self.runs.rows() == self.runs.count() {
            #[cfg(verus_keep_ghost)]
            proof! {
                let runs = self.runs;
                ends_apart(runs, tail as int, runs.size() - 1);
                ends_apart(runs, 0, tail as int);
                assert(runs.starts(0) < runs.ends(0));
                assert(runs.starts(tail as int) < runs.ends(tail as int));
            }
            return tail;
        }
        self.runs.at(tail)
    }

    /// The place of the probe row of `output` among those that wrote a row, and that row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), output < self.total(),
        ensures out.0 == self.place(output as int), out.1 == self.row(output as int),
    ))]
    fn placed(&self, output: usize) -> (usize, usize) {
        if output < self.identity { return (output, output); }
        let run = self.run_at(output - self.identity);
        #[cfg(verus_keep_ghost)]
        proof! {
            named(self.runs, output - self.identity, run as int);
            run_within(self.runs, run as int, output - self.identity);
        }
        (self.identity + run, *self.runs.item(run))
    }

    /// The probe row that wrote `output`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), output < self.total(),
        ensures out == self.row(output as int),
    ))]
    pub fn input_row(&self, output: usize) -> usize { self.placed(output).1 }

    /// Whether the output rows `start..end` are adjacent probe rows, each once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), start < end <= self.total(),
        ensures out ==> forall|output: int| start <= output < end
            ==> #[trigger] self.row(output) == self.row(start as int) + (output - start),
    ))]
    pub fn contiguous(&self, start: usize, end: usize) -> bool {
        let last = end - 1;
        let (first_place, first_row) = self.placed(start);
        let (last_place, last_row) = self.placed(last);
        #[cfg(verus_keep_ghost)]
        proof! { self.steps(start as int, last as int); }
        let adjacent = last_place - first_place == last - start && last_row - first_row == last - start;
        #[cfg(verus_keep_ghost)]
        proof! {
            if adjacent {
                assert forall|output: int| start <= output < end implies
                    #[trigger] self.row(output) == self.row(start as int) + (output - start) by {
                    self.steps(start as int, output);
                    self.steps(output, last as int);
                }
            }
        }
        adjacent
    }

    /// Where `span` starts to read the output rows `start..end`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), start <= end <= self.total(),
        ensures self.stands(out as int, start as int, end as int),
    ))]
    pub fn first_run(&self, start: usize, end: usize) -> usize {
        if start == end || end <= self.identity { return 0; }
        self.run_at(if start < self.identity { 0 } else { start - self.identity })
    }

    /// The probe row that wrote the output row `start`, how many rows it wrote from there on before `end`, and the run
    /// after them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), start < end <= self.total(), self.stands(run as int, start as int, end as int),
        ensures
            0 < out.1 <= end - start,
            forall|output: int| start <= output < start + out.1 ==> #[trigger] self.row(output) == out.0,
            self.stands(out.2 as int, start + out.1, end as int),
    ))]
    pub fn span(&self, run: usize, start: usize, end: usize) -> (usize, usize, usize) {
        if start < self.identity { return (start, 1, run); }
        let from = start - self.identity;
        let left = end - self.identity;
        let until = self.runs.end(run);
        let stop = if until < left { until } else { left };
        #[cfg(verus_keep_ghost)]
        proof! {
            let runs = self.runs;
            run_within(runs, run as int, from as int);
            assert forall|output: int| start <= output < start + (stop - from) implies
                #[trigger] self.row(output) == runs.items()[run as int] by {
                assert(runs.holds(run as int, output - self.identity));
                named(runs, output - self.identity, run as int);
            }
            if stop < left {
                assert(run + 1 < runs.size()) by {
                    if run + 1 == runs.size() { assert(runs.total() == runs.ends(run as int)); }
                }
                assert(runs.starts(run + 1) < runs.ends(run + 1));
                assert(runs.holds(run + 1, stop as int));
            }
        }
        (*self.runs.item(run), stop - from, run + 1)
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl ProbeRows {
    /// The memory of one run.
    pub const RUN_BYTES: usize = RowRuns::<usize>::RUN_BYTES;

    pub fn is_full(&self) -> bool { self.runs.count() == self.runs.capacity() }

    pub fn capacity(&self) -> usize { self.runs.capacity() }

    pub fn reserve_to(&mut self, runs: usize) { self.runs.reserve_to(runs); }
}
