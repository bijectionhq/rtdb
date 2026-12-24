//! What a walk over a fenced segment leaves out: nothing.

use crate::cut_walk::*;
use vstd::prelude::*;

verus! {

/// The first record of the walk that gives a time. Every newer record gave none.
pub open spec fn silent(record: Record) -> bool {
    record is Skip || record is Pending
}

/// The time of a cut comes from its newest batch or ended batch. `records` are read from the cut downward. The answer is the
/// index of the record that gave the time, or the number of records if none did.
pub fn the_newest_batch_gives_the_time(records: &[Record], base: u64, carried: Option<(u64, i64)>) -> (out: usize)
    ensures
        out <= records@.len(),
        forall|i: int| 0 <= i < out ==> silent(#[trigger] records@[i]),
        out < records@.len() ==> !silent(records@[out as int]),
{
    let mut at = 0usize;
    while at < records.len()
        invariant
            at <= records@.len(),
            forall|i: int| 0 <= i < at ==> silent(#[trigger] records@[i]),
        decreases records@.len() - at,
    {
        match read(records[at], base, carried) {
            Reads::On | Reads::Waits(_) => {}
            Reads::Timed(_) | Reads::Original(_) | Reads::Unproven => return at,
        }
        at = at + 1;
    }
    at
}

/// A walk takes each position of the segment once, whether the pages come whole or short. A short page is given up for its
/// last row alone. The answer counts the rows.
pub fn the_walk_reads_every_position_once(base: u64, cut: u64, page: u64, short: bool) -> (rows: u64)
    requires
        0 < base <= cut,
        0 < page,
    ensures
        rows == cut - base + 1,
{
    let mut through = cut;
    let mut rows = 0u64;
    while through >= base
        invariant
            0 < base <= cut,
            0 < page,
            base - 1 <= through <= cut,
            rows == cut - through,
        decreases through,
    {
        let from = if short { through } else { page_from(base, through, page) };
        let read = through - from + 1;
        match fenced_page(from, read, from, through) {
            Some(FencedPage::Complete) => {
                rows = rows + read;
                through = from - 1;
            }
            _ => return 0,
        }
    }
    rows
}

}
