//! One page of an ordered listing that is worked through key by key, as a value.
//!
//! A sweep that comes back later saves the last key that it took and lists what follows it. So the page gives its keys one by
//! one and in their order, each has to be taken before the next one comes, and the place to save is the last one taken. The
//! listing is over only where the page says that it is the last one and every key of it was taken. How many keys the page has
//! tells nothing: a store may give fewer than it was asked for although more follow.
//! `verification/verus/whole_walk` mounts this file, beside the walk over the pages that a provider names itself.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::page::Page;
#[cfg(verus_keep_ghost)]
use {rtdb_scalar::text_order::{text_order, texts_compare_by_their_bytes}, core::cmp::Ordering, vstd::prelude::*};

/// A key that does not follow the one before it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Disorder;

pub struct KeyPage<'a> {
    keys: &'a [String],
    more: bool,
    taken: usize,
    last: Option<String>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn text(key: Option<String>) -> Option<Seq<char>> {
    match key {
        Some(key) => Some(key@),
        None => None,
    }
}

impl<'a> KeyPage<'a> {
    pub closed spec fn keys(&self) -> Seq<String> { self.keys@ }

    /// The store found another key behind this page.
    pub closed spec fn more(&self) -> bool { self.more }

    /// How many of the keys were taken.
    pub closed spec fn taken(&self) -> int { self.taken as int }

    /// The last key that was taken, by this page or by an earlier one.
    pub closed spec fn last(&self) -> Option<Seq<char>> { text(self.last) }

    pub closed spec fn valid(&self) -> bool { self.taken <= self.keys@.len() }

    /// `key` comes after the last one taken.
    pub open spec fn follows(&self, key: Seq<char>) -> bool {
        self.last() matches Some(last) ==> text_order(last, key) == Ordering::Less
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> KeyPage<'a> {
    /// `page` is what the listing gave after `after`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.valid(), out.keys() == page.items(), out.more() == page.more(), out.taken() == 0,
            out.last() == match after { Some(after) => Some(after@), None => None::<Seq<char>> },
    ))]
    pub fn begin(after: Option<&str>, page: &'a Page<String>) -> Self {
        let last = match after {
            Some(after) => Some(after.to_owned()),
            None => None,
        };
        Self { keys: page.as_slice(), more: !page.is_last(), taken: 0, last }
    }

    /// The next key, which stays the next one until it is taken. `None`: every key of the page was taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out is None <==> self.taken() == self.keys().len(),
            out matches Some(Ok(key)) ==> key@ == self.keys()[self.taken()]@ && self.follows(key@),
            out matches Some(Err(_)) ==> !self.follows(self.keys()[self.taken()]@),
    ))]
    #[allow(clippy::indexing_slicing, reason = "The first line bounds the index.")]
    pub fn asks(&self) -> Option<Result<&'a str, Disorder>> {
        if self.taken >= self.keys.len() { return None; }
        let key: &'a String = &self.keys[self.taken];
        #[cfg(verus_keep_ghost)]
        proof! { texts_compare_by_their_bytes(); }
        match &self.last {
            Some(last) if *last >= *key => Some(Err(Disorder)),
            _ => Some(Ok(key.as_str())),
        }
    }

    /// Takes the next key: whatever the sweep does with it is done. Past the last key it changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).valid(),
        ensures
            final(self).valid(), final(self).keys() == old(self).keys(), final(self).more() == old(self).more(),
            old(self).taken() < old(self).keys().len() ==> final(self).taken() == old(self).taken() + 1
                && final(self).last() == Some(old(self).keys()[old(self).taken()]@),
            old(self).taken() == old(self).keys().len() ==> final(self).taken() == old(self).taken()
                && final(self).last() == old(self).last(),
    ))]
    #[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "The first line bounds the index and the sum.")]
    pub fn take(&mut self) {
        if self.taken >= self.keys.len() { return; }
        self.last = Some(self.keys[self.taken].clone());
        self.taken += 1;
    }

    /// Whether no key follows: every key was taken, and the store found none behind them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == (self.taken() == self.keys().len() && !self.more()),
    ))]
    pub fn is_last(&self) -> bool { self.taken >= self.keys.len() && !self.more }

    /// The place to go on from. `None` where no key was ever taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures text(out) == self.last()))]
    pub fn into_place(self) -> Option<String> { self.last }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::page::PageSize;

    use super::*;

    fn page(names: &[&str], limit: usize) -> Page<String> {
        Page::cut(names.iter().map(|&name| name.to_owned()).collect(), PageSize(limit))
    }

    #[test]
    fn a_page_that_is_left_early_goes_on_at_the_first_key_that_was_not_taken() {
        let listed = page(&["b", "c", "d"], 9);
        let mut walk = KeyPage::begin(Some("a"), &listed);
        assert_eq!(walk.asks(), Some(Ok("b")));
        assert_eq!(walk.asks(), Some(Ok("b")), "a key that nobody took stays the next one");
        walk.take();
        assert!(!walk.is_last());
        assert_eq!(walk.into_place().as_deref(), Some("b"));
    }

    #[test]
    fn a_listing_is_over_only_where_no_key_was_found_behind_the_page() {
        for (limit, over, place) in [(1, false, "b"), (2, true, "c"), (3, true, "c")] {
            let listed = page(&["b", "c"], limit);
            let mut walk = KeyPage::begin(None, &listed);
            while let Some(key) = walk.asks() { key.unwrap(); walk.take(); }
            assert_eq!(walk.is_last(), over);
            walk.take();
            assert_eq!(walk.into_place().as_deref(), Some(place));
        }
        let empty = page(&[], 1);
        assert!(KeyPage::begin(Some("a"), &empty).is_last());
        assert_eq!(KeyPage::begin(Some("a"), &empty).into_place().as_deref(), Some("a"));
    }

    #[test]
    fn a_key_that_does_not_follow_is_refused() {
        for listed in [page(&["a"], 9), page(&["\u{41}"], 9)] {
            assert_eq!(KeyPage::begin(Some("a"), &listed).asks(), Some(Err(Disorder)));
        }
        let listed = page(&["b", "b"], 9);
        let mut walk = KeyPage::begin(None, &listed);
        walk.take();
        let repeated = walk.asks().unwrap();
        assert_eq!(repeated.as_ref().err().copied(), Some(Disorder));
        assert_eq!(walk.asks(), Some(Err(Disorder)));
        assert!(!walk.is_last());
        assert_eq!(walk.into_place().as_deref(), Some("b"));
    }
}
