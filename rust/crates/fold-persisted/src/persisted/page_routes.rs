//! Which pages of a data file a read has to open, by what the file's page index says.
//!
//! The index of a file is damaged where it has no root: it leads to no page, although the file can hold rows. A reader that
//! took this for a file without rows would answer that nothing is there, so it refuses. An erase must not stop at a damaged
//! file, and must not leave a row behind either, so it reads every page. A reader also refuses an index whose leaves hold
//! another number of rows than the catalog records of the file. The Verus area `page_routes` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page index says of the pages that can hold a row that is looked for.
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(R))]
pub(super) enum Routes<R> {
    /// Only these pages can.
    To(R),
    /// Nothing says which, so each page can: the index has no root, or it was not read.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Routes<Vec<usize>> {
    /// The page can hold a row that is looked for.
    pub(super) closed spec fn can_hold(self, page: usize) -> bool {
        match self { Routes::To(pages) => pages@.contains(page), Routes::Unknown => true }
    }
}

/// The rows of the first `upto` leaves together.
#[verifier::opaque]
pub(super) open spec fn rows_of(leaves: Seq<Option<u64>>, upto: int) -> int
    decreases upto,
{
    if upto <= 0 { 0 } else { rows_of(leaves, upto - 1) + match leaves[upto - 1] { Some(rows) => rows as int, None => 0 } }
}

/// Each leaf records how many rows its page holds.
pub(super) closed spec fn all_counted(leaves: Seq<Option<u64>>) -> bool {
    forall|i: int| 0 <= i < leaves.len() ==> (#[trigger] leaves[i]) is Some
}

proof fn rows_grow(leaves: Seq<Option<u64>>, from: int, to: int)
    requires 0 <= from <= to <= leaves.len(),
    ensures 0 <= rows_of(leaves, from) <= rows_of(leaves, to),
    decreases to,
{
    reveal(rows_of);
    if from < to { rows_grow(leaves, from, to - 1); } else if 0 < from { rows_grow(leaves, from - 1, from - 1); }
}

}

/// Whether a page index leads to every row of its data file: its `leaves` hold as many rows as are `recorded` of the file.
/// Where the record or a leaf has no count, nothing can be judged before the file is opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    recorded matches Some(rows) ==> (all_counted(leaves@) ==> out == (rows_of(leaves@, leaves@.len() as int) == rows)),
    recorded is None || !all_counted(leaves@) ==> out,
))]
pub(super) fn leads_to_every_row(leaves: &[Option<u64>], recorded: Option<u64>) -> bool {
    let Some(recorded) = recorded else { return true };
    let mut sum = Some(0u64);
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows_of(leaves@, 0) == 0) by { reveal(rows_of); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= leaves@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] leaves@[i]) is Some,
            match sum { Some(sum) => rows_of(leaves@, at as int) == sum, None => rows_of(leaves@, at as int) > u64::MAX },
        decreases leaves@.len() - at,
    ))]
    while at < leaves.len() {
        #[cfg(verus_keep_ghost)]
        proof! { rows_grow(leaves@, at as int, at as int + 1); }
        let Some(rows) = leaves[at] else { return true };
        #[cfg(verus_keep_ghost)]
        proof! { assert(rows_of(leaves@, at + 1) == rows_of(leaves@, at as int) + rows) by { reveal(rows_of); } }
        sum = match sum { Some(sum) => sum.checked_add(rows), None => None };
        at += 1;
    }
    match sum { Some(sum) => sum == recorded, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R> Routes<R> {
    /// The pages for a reader, which has an answer only where the index names them. None is a refusal, never "no page".
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match self { Routes::To(routed) => out == Some(routed), Routes::Unknown => out is None },
    ))]
    pub(super) fn for_reader(self) -> Option<R> {
        match self { Routes::To(routed) => Some(routed), Routes::Unknown => None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Routes<Vec<usize>> {
    /// The pages that an erase reads of a file of `count` pages: each that can hold a row, and all where nothing says which.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|page: usize| page < count && self.can_hold(page) ==> #[trigger] out@.contains(page),
        self matches Routes::To(pages) ==> out == pages,
    ))]
    pub(super) fn for_erase(self, count: usize) -> Vec<usize> {
        let pages = match self { Routes::To(pages) => return pages, Routes::Unknown => every_page(count) };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|page: usize| page < count implies #[trigger] pages@.contains(page) by { assert(pages@[page as int] == page); }
        }
        pages
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() == count, forall|i: int| 0 <= i < count ==> #[trigger] out@[i] == i,
))]
fn every_page(count: usize) -> Vec<usize> {
    let mut pages = Vec::new();
    let mut page = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant page <= count, pages@.len() == page, forall|i: int| 0 <= i < page ==> #[trigger] pages@[i] == i,
        decreases count - page,
    ))]
    while page < count {
        pages.push(page);
        page += 1;
    }
    pages
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Routes, leads_to_every_row};

    #[test]
    fn an_index_leads_to_every_row_that_is_recorded() {
        assert!(leads_to_every_row(&[Some(2), Some(3)], Some(5)));
        assert!(!leads_to_every_row(&[Some(2)], Some(5)));
        assert!(!leads_to_every_row(&[Some(u64::MAX), Some(1)], Some(0)));
        assert!(leads_to_every_row(&[], Some(0)), "a file without a row has no leaf");
        assert!(leads_to_every_row(&[Some(2), None], Some(9)) && leads_to_every_row(&[Some(2)], None));
    }

    #[test]
    fn an_index_without_a_root_stops_a_reader_and_sends_an_erase_to_every_page() {
        assert_eq!(Routes::<Vec<usize>>::Unknown.for_reader(), None);
        assert_eq!(Routes::Unknown.for_erase(3), [0, 1, 2]);
        assert_eq!(Routes::To(vec![2]).for_reader(), Some(vec![2]));
        assert_eq!(Routes::To(vec![2]).for_erase(3), [2]);
        assert!(Routes::To(Vec::new()).for_erase(3).is_empty(), "the index says that no page holds one");
    }
}
