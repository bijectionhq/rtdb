//! One page of an ordered listing.
//!
//! A page is its items and whether more follow. The reader asks for one item past the page ([`PageSize::ask`]), and
//! [`Page::cut`] judges by it. So an empty page is always the end, and a page with more after it has a last item, at which
//! the next one goes on. A page put together from the pages of several listings is a [`crate::page_merge::Part`].
//!
//! To read a listing in pages:
//!
//! - Take the size from the request with [`PageSize`]. No limit is harmful: zero asks for one item.
//! - List it and [`cut`](Page::cut) the run. A register listing (`RegisterStore::list`) is such a page already.
//! - Take the position of the next page from [`Page::resume`] before the items are turned into an answer.
//! - A cursor that the client keeps names its [`question`](Cursor::question): everything on which the listing depends, the
//!   reader's scope included where the listing depends on it. Rights that only allow the call are judged on every request.
//!
//! `verification/verus/paging` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

/// How many items a page holds at most. Every number stands for a size that lets a reader advance.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PageSize(pub usize);

/// The items of one page. They are the first of what was left when the page was read.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub struct Page<T> {
    items: Vec<T>,
    more: bool,
}

/// Where a listing goes on, and the question that it belongs to.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Cursor<Q, K> {
    pub question: Q,
    pub after: K,
}

#[cfg(verus_keep_ghost)]
verus! {

impl PageSize {
    pub open spec fn holds(self) -> int {
        if self.0 == 0 { 1 } else if self.0 == usize::MAX { usize::MAX - 1 } else { self.0 as int }
    }
}

impl<T> Page<T> {
    pub closed spec fn items(self) -> Seq<T> { self.items@ }
    pub closed spec fn more(self) -> bool { self.more }

    /// The page is the start of `found`, which was read for `size`.
    pub open spec fn starts(self, found: Seq<T>, size: PageSize) -> bool {
        if found.len() > size.holds() {
            self.more() && self.items() == found.take(size.holds())
        } else {
            !self.more() && self.items() == found
        }
    }
}

/// `==` tells two values apart exactly when they differ.
pub open spec fn exact<T: PartialEq>() -> bool {
    T::obeys_eq_spec() && forall|a: T, b: T| #[trigger] a.eq_spec(&b) <==> a == b
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageSize {
    /// The most items of one page: at least one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(), 1 <= out < usize::MAX))]
    pub fn most(self) -> usize {
        if self.0 == 0 { 1 } else if self.0 == usize::MAX { usize::MAX - 1 } else { self.0 }
    }

    /// How many items the reader asks for: the page, and the one that tells whether more follow.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds() + 1))]
    pub fn ask(self) -> usize { self.most() + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Page<T> {
    /// The page at the start of `found`, the first [`ask`](PageSize::ask) items that are left, or all where fewer are.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.starts(found@, size)))]
    pub fn cut(found: Vec<T>, size: PageSize) -> Self {
        let mut items = found;
        let more = items.len() > size.most();
        if more { items.truncate(size.most()); }
        Self { items, more }
    }

    /// The item after which the next page goes on. No item ends the listing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> self.more() && self.items().len() > 0,
            out matches Some(last) ==> *last == self.items().last(),
    ))]
    pub fn resume(&self) -> Option<&T> { if self.more { self.items.as_slice().last() } else { None } }

    /// Whether the listing ends with this page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.more()))]
    pub fn is_last(&self) -> bool { !self.more }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.items()))]
    pub fn as_slice(&self) -> &[T] { self.items.as_slice() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.items()))]
    pub fn into_items(self) -> Vec<T> { self.items }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Q: PartialEq, K> Cursor<Q, K> {
    /// The position, for the question that the cursor was issued for and no other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            Q::obeys_eq_spec() ==> (out is Some <==> self.question.eq_spec(asked)),
            exact::<Q>() ==> (out is Some <==> self.question == *asked),
            out matches Some(after) ==> after == self.after,
    ))]
    pub fn open(self, asked: &Q) -> Option<K> { if self.question == *asked { Some(self.after) } else { None } }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_of_every_size_tell_each_item_once() {
        let all: Vec<u32> = (0..7).collect();
        for limit in [0, 1, 2, 3, 6, 7, 8, usize::MAX] {
            let size = PageSize(limit);
            let (mut told, mut after) = (Vec::new(), None);
            loop {
                let found = all.iter().copied().filter(|item| after.is_none_or(|after| *item > after)).take(size.ask()).collect();
                let page = Page::cut(found, size);
                after = page.resume().copied();
                told.extend(page.into_items());
                if after.is_none() { break; }
            }
            assert_eq!(told, all, "limit {limit}");
        }
    }

    #[test]
    fn a_page_that_ends_on_its_last_item_says_so() {
        let page = Page::cut(vec![4, 5], PageSize(2));
        assert_eq!(page.resume(), None);
        assert!(page.is_last());
        assert!(!Page::cut(vec![4, 5, 6], PageSize(2)).is_last());
        assert_eq!(Page::<u8>::cut(vec![], PageSize(0)).resume(), None);
    }

    #[test]
    fn a_cursor_opens_for_its_own_question() {
        let cursor = Cursor { question: ("cell", "pool"), after: 9 };
        assert_eq!(cursor.clone().open(&("cell", "pool")), Some(9));
        assert_eq!(cursor.open(&("cell", "other")), None);
    }
}
