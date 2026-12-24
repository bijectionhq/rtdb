// What a range read of a timestamp stream relies on.

use crate::directory::Entry;
use crate::page::{agrees, read_page, Taken};
use vstd::prelude::*;

verus! {

/// STAMP-PAGE-1: a page that is passed over has no row in the range, and one that is only counted has no row outside it.
fn no_row_is_missed(input: &[u8], entry: &Entry, rows: usize, from: i64, to: i64, page: Ghost<Seq<i64>>)
    requires agrees(page@, *entry, true),
{
    let mut rest = input;
    let taken = read_page(&mut rest, entry, rows, true, from, to, true);
    if let Ok(taken) = taken {
        match taken {
            Taken::Before | Taken::After => {
                assert(forall|i: int| 0 <= i < page@.len() ==> !(from <= #[trigger] page@[i] <= to));
            }
            Taken::Within => {
                assert(forall|i: int| 0 <= i < page@.len() ==> from <= #[trigger] page@[i] <= to);
            }
            Taken::Rows(_) => {}
        }
    }
}

/// STAMP-PAGE-2: a read that asks for the rows of every page gets them.
fn a_whole_read_passes_over_none(input: &[u8], entry: &Entry, rows: usize, ordered: bool, page: Ghost<Seq<i64>>)
    requires agrees(page@, *entry, ordered),
{
    let mut rest = input;
    let taken = read_page(&mut rest, entry, rows, ordered, i64::MIN, i64::MAX, false);
    if let Ok(taken) = taken {
        assert(page@[0] == entry.first);
        assert(taken is Rows);
    }
}

}
