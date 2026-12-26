//! The rows that `LIMIT` and `OFFSET` keep, page by page.
//!
//! [`RowSlice::take`] names the rows of one page that belong to the slice and moves the bounds past the page. The parts
//! taken from the pages, in order, are the slice of all rows (`a_page_and_the_rest`, Lean `RTDB.Query.Semantics.slice`
//! and `slice_append`). `verification/verus/row_slice` mounts this file, and link area `row_slice` proves the numbers
//! equal to the Lean ones.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is left to pass over and to keep of the rows that are not read yet.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RowSlice {
    offset: u64,
    fetch: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What is left of `count` once `gone` are taken from it.
// lean-link: row_slice = RTDB.Query.Semantics.offsetAfter
pub open spec fn less(count: nat, gone: nat) -> nat {
    if count <= gone { 0 } else { (count - gone) as nat }
}

/// Where the slice of `len` rows starts.
// lean-link: row_slice = RTDB.Query.Semantics.sliceStart
pub open spec fn slice_start(offset: nat, len: nat) -> nat {
    if offset <= len { offset } else { len }
}

/// Exclusive end of a bounded list page.
// lean-link: row_slice = RTDB.Query.Semantics.sliceEnd
pub open spec fn page_end_spec(offset: nat, width: nat, len: nat) -> nat {
    if offset + width <= len { offset + width } else { len }
}

/// How many of `len` rows the slice keeps.
// lean-link: row_slice = RTDB.Query.Semantics.sliceLength
pub open spec fn slice_length(offset: nat, fetch: Option<nat>, len: nat) -> nat {
    match fetch {
        Some(count) => if count <= less(len, offset) { count } else { less(len, offset) },
        None => less(len, offset),
    }
}

/// What a page of `len` rows leaves of the count.
// lean-link: row_slice = RTDB.Query.Semantics.fetchAfter
pub open spec fn fetch_after(offset: nat, fetch: Option<nat>, len: nat) -> Option<nat> {
    match fetch {
        Some(count) => Some(less(count, less(len, offset))),
        None => None,
    }
}

impl RowSlice {
    pub closed spec fn bounds(self) -> (u64, Option<u64>) { (self.offset, self.fetch) }

    /// The rows still to pass over.
    pub closed spec fn passes(self) -> nat { self.offset as nat }

    /// The rows still to keep, when they are bounded.
    pub closed spec fn keeps(self) -> Option<nat> {
        match self.fetch { Some(fetch) => Some(fetch as nat), None => None }
    }

    pub open spec fn start(self, len: nat) -> nat { slice_start(self.passes(), len) }

    pub open spec fn count(self, len: nat) -> nat { slice_length(self.passes(), self.keeps(), len) }

    /// The bounds past `len` rows.
    pub closed spec fn after(self, len: nat) -> Self {
        RowSlice {
            offset: less(self.offset as nat, len) as u64,
            fetch: match self.fetch {
                Some(fetch) => Some(less(fetch as nat, less(len, self.offset as nat)) as u64),
                None => None,
            },
        }
    }

    pub proof fn a_page_moves_the_bounds(self, len: nat)
        ensures
            self.after(len).passes() == less(self.passes(), len),
            self.after(len).keeps() == fetch_after(self.passes(), self.keeps(), len),
    {
    }

    pub closed spec fn done(self) -> bool { self.offset == 0 && self.fetch == Some(0u64) }

    /// The rows that the slice keeps. Lean `RTDB.Query.Semantics.slice`.
    pub open spec fn of<T>(self, rows: Seq<T>) -> Seq<T> {
        rows.subrange(self.start(rows.len()) as int, (self.start(rows.len()) + self.count(rows.len())) as int)
    }

    /// The slice of a page and the rows after it is the part of the page, then the slice of the rest by the bounds past
    /// the page. Lean `RTDB.Query.Semantics.slice_append`.
    pub proof fn a_page_and_the_rest<T>(self, page: Seq<T>, rest: Seq<T>)
        ensures self.of(page + rest) == self.of(page) + self.after(page.len()).of(rest),
    {
        let (whole, first, second) = (self.of(page + rest), self.of(page), self.after(page.len()).of(rest));
        assert(whole.len() == first.len() + second.len());
        assert forall|at: int| 0 <= at < whole.len() implies whole[at] == #[trigger] (first + second)[at] by {}
        assert(whole =~= first + second);
    }

    /// A finished slice keeps none of the rows that are not read yet, so its input can close.
    pub proof fn a_finished_slice_keeps_nothing<T>(self, rest: Seq<T>)
        requires self.done(),
        ensures self.of(rest) == Seq::<T>::empty(),
    {
        assert(self.of(rest) =~= Seq::<T>::empty());
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowSlice {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.bounds() == (offset, fetch)))]
    pub fn new(offset: u64, fetch: Option<u64>) -> Self { Self { offset, fetch } }

    /// How many rows still come before the slice.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.bounds().0))]
    pub fn offset(self) -> u64 { self.offset }

    /// Whether no further row has to be read. A slice of no rows still reads those before it, for their errors.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.done()))]
    pub fn is_done(self) -> bool {
        match self.fetch {
            Some(fetch) => self.offset == 0 && fetch == 0,
            None => false,
        }
    }

    /// Moves past `rows` rows that the input left out unread. `false`, and no move, when some of them belong to the slice.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (rows <= old(self).bounds().0),
            out ==> *final(self) == old(self).after(rows as nat) && old(self).count(rows as nat) == 0,
            !out ==> *final(self) == *old(self),
    ))]
    pub fn pass(&mut self, rows: u64) -> bool {
        if !may_pass(self.offset, rows) { return false; }
        self.offset = self.offset - rows;
        true
    }

    /// Takes the slice's part of the next page of `len` rows: where it starts and how many rows it has.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0 == old(self).start(len as nat), out.1 == old(self).count(len as nat), out.0 + out.1 <= len,
            *final(self) == old(self).after(len as nat),
    ))]
    pub fn take(&mut self, len: usize) -> (usize, usize) {
        let start = if self.offset < len as u64 { self.offset as usize } else { len };
        let left = len - start;
        let count = match self.fetch {
            Some(fetch) => if fetch < left as u64 { fetch as usize } else { left },
            None => left,
        };
        self.offset = self.offset - start as u64;
        self.fetch = match self.fetch {
            Some(fetch) => Some(fetch - count as u64),
            None => None,
        };
        (start, count)
    }
}

/// A cursor may skip any prefix up to the offset without spending the fetch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows <= offset)))]
// lean-link: row_slice = RTDB.Query.Semantics.mayPass
pub(crate) fn may_pass(offset: u64, rows: u64) -> bool {
    rows <= offset
}

/// Even a zero page request must make progress on a nonempty list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out > 0, out == (if requested == 0 { 1usize } else { requested }),
))]
pub(crate) fn page_width(requested: usize) -> usize {
    if requested == 0 { 1 } else { requested }
}

/// The same exclusive end for materialized, packed, computed and integer-series pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == page_end_spec(offset as nat, width as nat, len as nat),
        out == (if offset + width < len { offset + width } else { len as int }),
        offset <= len ==> offset <= out <= len,
        offset < len && width > 0 ==> offset < out,
))]
pub(crate) fn page_end(offset: usize, width: usize, len: usize) -> usize {
    let end = offset.saturating_add(width);
    if end < len { end } else { len }
}

/// Only an indexed series can skip its final short page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= remaining, out <= requested,
        indexed && requested >= remaining ==> out == remaining,
        !(indexed && requested >= remaining) && page == 0 ==> out == 0,
        !(indexed && requested >= remaining) && page > 0 ==> {
            let limit = if requested < remaining { requested as int } else { remaining as int };
            out == limit - limit % (page as int)
        },
))]
pub(crate) fn complete_rows(remaining: usize, requested: u64, page: usize, indexed: bool) -> usize {
    if indexed && requested >= remaining as u64 { return remaining; }
    if page == 0 { return 0; }
    let limit = if requested < remaining as u64 { requested as usize } else { remaining };
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_mod_bound(limit as int, page as int);
        if limit < page {
            vstd::arithmetic::div_mod::lemma_small_mod(limit as nat, page as nat);
        }
    }
    limit - limit % page
}

/// Emitted and skipped pages advance relation ordinality by the same amount.
/// An empty page needs no successor even at the last signed ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (len <= i64::MAX && previous + len <= i64::MAX),
        out matches Some(span) ==> span.1 == previous + len,
        out matches Some(span) ==> span.0 == previous + (if len == 0 { 0int } else { 1int }),
))]
pub(crate) fn ordinal_span(previous: i64, len: u64) -> Option<(i64, i64)> {
    if len > i64::MAX as u64 { return None; }
    match previous.checked_add(len as i64) {
        None => None,
        Some(end) => Some((if len == 0 { previous } else { previous + 1 }, end)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn list_pages_progress_and_stop_at_the_last_row() {
        assert_eq!(page_end(0, page_width(0), 3), 1);
        assert_eq!(page_end(1, page_width(1), 3), 2);
        assert_eq!(page_end(2, page_width(usize::MAX), 3), 3);
        assert_eq!(page_end(3, page_width(1), 3), 3);
    }

    #[test]
    fn only_a_known_series_end_allows_a_short_skip() {
        assert_eq!(complete_rows(11, 11, 4, false), 8);
        assert_eq!(complete_rows(11, 10, 4, true), 8);
        assert_eq!(complete_rows(11, 11, 4, true), 11);
        assert_eq!(complete_rows(11, u64::MAX, 4, false), 8);
    }

    #[test]
    fn skipped_ordinals_precede_the_next_page() {
        let (_, skipped) = ordinal_span(3, 5).unwrap();
        assert_eq!(ordinal_span(skipped, 2), Some((9, 10)));
        assert_eq!(ordinal_span(i64::MAX, 0), Some((i64::MAX, i64::MAX)));
        assert_eq!(ordinal_span(i64::MAX, 1), None);
        assert_eq!(ordinal_span(0, u64::MAX), None);
    }

    #[test]
    fn the_parts_of_the_pages_are_the_slice_of_all_rows() {
        let rows: Vec<u64> = (0..7).collect();
        for offset in 0..9 {
            for fetch in (0..9).map(Some).chain([None]) {
                for page in 1..=8 {
                    let mut slice = RowSlice::new(offset, fetch);
                    let mut kept = Vec::new();
                    for rows in rows.chunks(page) {
                        let (start, count) = slice.take(rows.len());
                        kept.extend_from_slice(&rows[start..start + count]);
                    }
                    let whole: Vec<u64> = rows.iter().copied().skip(offset as usize).take(fetch.map_or(usize::MAX, |count| count as usize)).collect();
                    assert_eq!(kept, whole, "offset {offset}, fetch {fetch:?}, pages of {page}");
                }
            }
        }
    }

    #[test]
    fn a_partial_skip_leaves_the_fetch_for_the_next_page() {
        let mut slice = RowSlice::new(7, Some(2));
        assert!(slice.pass(5));
        assert!(!slice.pass(3));
        assert_eq!(slice.take(3), (2, 1));
        assert_eq!(slice.take(3), (0, 1));
        assert!(slice.is_done());
        assert!(slice.pass(0));
        assert!(!slice.pass(1));
    }

    #[test]
    fn only_rows_before_the_slice_are_passed_unread() {
        let mut slice = RowSlice::new(3, Some(1));
        assert!(!slice.pass(4));
        assert_eq!(slice, RowSlice::new(3, Some(1)));
        assert!(slice.pass(3) && !slice.is_done());
        assert_eq!(slice.take(2), (0, 1));
        assert!(slice.is_done());
        assert!(!RowSlice::new(1, Some(0)).is_done());
    }
}
