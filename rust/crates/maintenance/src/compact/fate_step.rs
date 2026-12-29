//! Whether a merge keeps a version, and until when it can be current.
//!
//! A cell is a part of a version's valid time with the system time the first newer version the merge read replaced it,
//! or the last timestamp where none did. The merge leaves a version out only when no cell can be read from the horizon
//! on, and dates a version it keeps by a time that passes every cell.
//!
//! `verification/verus/compaction_step` mounts this file. Its law `a_merge_keeps_the_newest` says what the reads get.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::horizon_step::system_cell_closed;
#[cfg(verus_keep_ghost)]
use super::horizon_step::cell_closed_by_horizon;

/// What the cells met so far decide for one version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct CellsSeen {
    last_prunable: Option<i64>,
    readable: bool,
    end: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first coordinate at which nothing of a cell `(lower, upper, closed)` is current any more.
// lean-link: compaction_step
pub open spec fn end_of(cell: (i64, i64, i64)) -> i64 {
    if cell.1 < cell.2 { cell.1 } else { cell.2 }
}

/// There is a last time no read can ask for, and no cell is current after it.
// lean-link: compaction_step
pub open spec fn all_closed(cells: Seq<(i64, i64, i64)>, last_prunable: Option<i64>) -> bool {
    last_prunable matches Some(last) && forall|i: int| 0 <= i < cells.len() ==> cell_closed_by_horizon(
        (#[trigger] cells[i]).0 as int, cells[i].1 as int, cells[i].2 as int, last as int)
}

/// `end` passes every cell.
// lean-link: compaction_step
pub open spec fn passes(end: i64, cells: Seq<(i64, i64, i64)>) -> bool {
    forall|i: int| 0 <= i < cells.len() ==> end_of(#[trigger] cells[i]) <= end
}

impl CellsSeen {
    pub closed spec fn tells(self, cells: Seq<(i64, i64, i64)>, last_prunable: Option<i64>) -> bool {
        &&& self.last_prunable == last_prunable
        &&& self.readable == !all_closed(cells, last_prunable)
        &&& passes(self.end, cells)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellsSeen {
    /// Before any cell. `last_prunable` is the last time before the first readable one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.tells(Seq::empty(), last_prunable)))]
    pub(crate) fn none(last_prunable: Option<i64>) -> CellsSeen {
        CellsSeen { last_prunable, readable: last_prunable.is_none(), end: i64::MIN }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|cells: Seq<(i64, i64, i64)>, last_prunable: Option<i64>| #[trigger] self.tells(cells, last_prunable)
            ==> out.tells(cells.push((lower, upper, closed)), last_prunable),
    ))]
    pub(crate) fn with(self, lower: i64, upper: i64, closed: i64) -> CellsSeen {
        let shut = match self.last_prunable {
            Some(last) => system_cell_closed(lower, upper, closed, last),
            None => false,
        };
        let cell_end = if upper < closed { upper } else { closed };
        let end = if self.end < cell_end { cell_end } else { self.end };
        let out = CellsSeen { last_prunable: self.last_prunable, readable: self.readable || !shut, end };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|cells: Seq<(i64, i64, i64)>, last_prunable: Option<i64>| #[trigger] self.tells(cells, last_prunable)
                implies out.tells(cells.push((lower, upper, closed)), last_prunable) by {
                let next = cells.push((lower, upper, closed));
                assert(next[cells.len() as int] == (lower, upper, closed));
                assert(forall|i: int| 0 <= i < cells.len() ==> #[trigger] next[i] == cells[i]);
                if all_closed(next, last_prunable) {
                    assert forall|i: int| 0 <= i < cells.len() implies cell_closed_by_horizon(
                        (#[trigger] cells[i]).0 as int, cells[i].1 as int, cells[i].2 as int, last_prunable->0 as int) by {
                        assert(next[i] == cells[i]);
                    }
                }
            }
        }
        out
    }

    /// Until when the version can be current, or `None` where the merge leaves it out. A `marker` is an erase, or shares
    /// its time with one, and stays with the current rows. A version with a position stays readable at its own time
    /// `system_from`, where the order of files and not of times may decide.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|cells: Seq<(i64, i64, i64)>, last_prunable: Option<i64>| #[trigger] self.tells(cells, last_prunable) ==> match out {
            Some(end) => passes(end, cells) && (marker ==> end == i64::MAX) && (placed is Some ==> placed->0 <= end),
            None => !marker && all_closed(cells, last_prunable),
        },
    ))]
    pub(crate) fn current_until(self, marker: bool, placed: Option<i64>) -> Option<i64> {
        if marker { return Some(i64::MAX); }
        if !self.readable { return None; }
        match placed {
            Some(system_from) if self.end < system_from => Some(system_from),
            _ => Some(self.end),
        }
    }
}

/// Whether a file dated `days` after the epoch may take a version that is current until `end`. A read skips a file from
/// its date on, so a date before that time would hide the version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (end <= days * 86_400_000_000 && days * 86_400_000_000 <= i64::MAX)))]
pub(crate) fn date_holds(days: i64, end: i64) -> bool {
    let micros = days as i128 * 86_400_000_000;
    end as i128 <= micros && micros <= i64::MAX as i128
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(cells: &[(i64, i64, i64)], last_prunable: Option<i64>) -> CellsSeen {
        cells.iter().fold(CellsSeen::none(last_prunable), |seen, &(lower, upper, closed)| seen.with(lower, upper, closed))
    }

    #[test]
    fn a_version_is_left_out_only_when_every_cell_closed_before_the_horizon() {
        assert_eq!(seen(&[(0, 5, 3), (5, 9, 4)], Some(4)).current_until(false, None), None);
        assert_eq!(seen(&[(0, 5, 3), (5, 9, 6)], Some(4)).current_until(false, None), Some(6));
        assert_eq!(seen(&[(0, 9, 5)], Some(4)).current_until(false, Some(5)), Some(5), "written and replaced at the floor");
        assert_eq!(seen(&[(0, 5, 3)], None).current_until(false, None), Some(3), "no horizon leaves nothing out");
        assert_eq!(seen(&[(0, 5, i64::MAX)], Some(i64::MAX)).current_until(false, None), Some(5), "an open cell never closes");
        assert_eq!(seen(&[(0, 5, 3)], Some(4)).current_until(true, None), Some(i64::MAX), "a marker stays");
        assert_eq!(seen(&[(0, 5, 3)], None).current_until(false, Some(8)), Some(8), "a version stays readable at its own time");
    }

    #[test]
    fn a_date_holds_only_what_ends_by_it() {
        assert!(date_holds(1, 86_400_000_000));
        assert!(!date_holds(1, 86_400_000_001));
        assert!(!date_holds(i64::MAX, 0), "a date past the last timestamp");
    }
}
