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

/// A walk takes each position of the segment once, whether its pages come whole or short. `short` says of each page in turn
/// that it came short: such a page is given up for its last row alone. The answer counts the rows, and there is one only if
/// `short` spoke of every page.
pub fn the_walk_reads_every_position_once(base: u64, cut: u64, page: u64, short: &[bool]) -> (rows: Option<u64>)
    requires
        0 < base <= cut,
        0 < page,
    ensures
        rows matches Some(rows) ==> rows == cut - base + 1,
        short@.len() > cut - base ==> rows is Some,
{
    let mut down = Down::begin(base, cut);
    let mut rows = 0u64;
    let mut pages = 0usize;
    while pages < short.len()
        invariant
            0 < base <= cut,
            0 < page,
            down.base() == base,
            0 <= down.left(),
            rows + down.left() == cut - base + 1,
            pages <= rows,
            pages <= short@.len(),
        decreases short@.len() - pages,
    {
        let Some((first, through)) = down.asks(page) else { return Some(rows); };
        let from = if short[pages] { through } else { first };
        let read = through - from + 1;
        match fenced_page(from, read, from, through) {
            Some(FencedPage::Complete) => {
                rows = rows + read;
                down.went(from);
            }
            _ => { assert(false); }
        }
        pages = pages + 1;
    }
    if down.asks(page).is_none() { Some(rows) } else { None }
}

}
