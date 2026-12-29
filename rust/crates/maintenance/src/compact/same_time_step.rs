//! What the rows of one level-0 file at one system time leave of each other.
//!
//! The newest row written at a time decides each instant it covers, so an older one keeps only the instants no newer row of
//! that time covers. `verification/verus/compaction_step` mounts this file. Its law
//! `a_same_time_row_goes_only_where_a_newer_one_decides` says what the reads get.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a row stays whole although newer rows of its time cover it. A cut can fall between two positions of one time,
/// so a row with a position may be the newest a read admits. A redaction has no payload to split.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (positioned || commit_position != 0 || redacted)))]
pub(crate) fn stays_whole(positioned: bool, commit_position: u32, redacted: bool) -> bool {
    positioned || commit_position != 0 || redacted
}

/// Whether a part of a row's valid time stays, where the rows of its time met before it end it at `system_to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (system_from < system_to)))]
pub(crate) fn part_stays(system_from: i64, system_to: i64) -> bool {
    system_from < system_to
}

/// The parts of one row met so far, and how many of them stay.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PartsSeen {
    system_from: i64,
    staying: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Some part of `cells` stays for a row written at `system_from`. A cell is `(valid_from, valid_to, system_to)`.
pub open spec fn some_part_stays(cells: Seq<(i64, i64, i64)>, system_from: i64) -> bool {
    exists|i: int| 0 <= i < cells.len() && system_from < (#[trigger] cells[i]).2
}

impl PartsSeen {
    pub closed spec fn tells(self, cells: Seq<(i64, i64, i64)>, system_from: i64) -> bool {
        self.system_from == system_from && (self.staying > 0) == some_part_stays(cells, system_from)
    }
    pub closed spec fn count(self) -> u64 { self.staying }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartsSeen {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.tells(Seq::empty(), system_from), out.count() == 0))]
    pub(crate) fn none(system_from: i64) -> PartsSeen { PartsSeen { system_from, staying: 0 } }

    /// After one more part, which the rows of the row's time end at `system_to`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|cells: Seq<(i64, i64, i64)>, system_from: i64, lower: i64, upper: i64|
            #[trigger] self.tells(cells, system_from)
            ==> #[trigger] out.tells(cells.push((lower, upper, system_to)), system_from),
    ))]
    pub(crate) fn with(self, system_to: i64) -> PartsSeen {
        let staying = if part_stays(self.system_from, system_to) && self.staying < u64::MAX { self.staying + 1 } else { self.staying };
        let out = PartsSeen { system_from: self.system_from, staying };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|cells: Seq<(i64, i64, i64)>, system_from: i64, lower: i64, upper: i64|
                #[trigger] self.tells(cells, system_from)
                implies #[trigger] out.tells(cells.push((lower, upper, system_to)), system_from) by {
                let next = cells.push((lower, upper, system_to));
                assert(next[cells.len() as int] == (lower, upper, system_to));
                assert(forall|i: int| 0 <= i < cells.len() ==> #[trigger] next[i] == cells[i]);
                if some_part_stays(cells, system_from) {
                    let i = choose|i: int| 0 <= i < cells.len() && system_from < (#[trigger] cells[i]).2;
                    assert(system_from < next[i].2);
                }
                if some_part_stays(next, system_from) && !(system_from < system_to) {
                    let i = choose|i: int| 0 <= i < next.len() && system_from < (#[trigger] next[i]).2;
                    assert(system_from < cells[i].2);
                }
            }
        }
        out
    }

    /// How many parts stay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.count(),
        forall|cells: Seq<(i64, i64, i64)>, system_from: i64| #[trigger] self.tells(cells, system_from)
            ==> (out == 0) == !some_part_stays(cells, system_from),
    ))]
    pub(crate) fn staying(self) -> u64 { self.staying }
}
