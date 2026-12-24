//! One page of an ordered listing that is worked through key by key, as a value.
//!
//! A sweep that comes back later saves the last key that it took and lists what follows it. So the page gives its keys one by
//! one and in their order, each has to be taken before the next one comes, and the place to save is the last one taken. The
//! listing is over only where the page was shorter than asked for and every key of it was taken.
//! `verification/verus/whole_walk` mounts this file, beside the walk over the pages that a provider names itself.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use {rtdb_value::text_order::{text_order, texts_compare_by_their_bytes}, core::cmp::Ordering, vstd::prelude::*};

/// A key that does not follow the one before it.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub struct Disorder;

pub struct KeyPage<'a> {
    keys: &'a [String],
    limit: usize,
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

    pub closed spec fn limit(&self) -> usize { self.limit }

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
    /// `keys` are what a listing of at most `limit` keys after `after` gave.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.valid(), out.keys() == keys@, out.limit() == limit, out.taken() == 0,
            out.last() == match after { Some(after) => Some(after@), None => None::<Seq<char>> },
    ))]
    pub fn begin(after: Option<&str>, keys: &'a [String], limit: usize) -> Self {
        let last = match after {
            Some(after) => Some(after.to_owned()),
            None => None,
        };
        Self { keys, limit, taken: 0, last }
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
            final(self).valid(), final(self).keys() == old(self).keys(), final(self).limit() == old(self).limit(),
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

    /// Whether no key follows: every key was taken, and the listing had room for more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == (self.taken() == self.keys().len() && self.keys().len() < self.limit()),
    ))]
    pub fn is_last(&self) -> bool { self.taken >= self.keys.len() && self.keys.len() < self.limit }

    /// The place to go on from. `None` where no key was ever taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures text(out) == self.last()))]
    pub fn into_place(self) -> Option<String> { self.last }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(names: &[&str]) -> Vec<String> { names.iter().map(|&name| name.to_owned()).collect() }

    #[test]
    fn a_page_that_is_left_early_goes_on_at_the_first_key_that_was_not_taken() {
        let listed = keys(&["b", "c", "d"]);
        let mut page = KeyPage::begin(Some("a"), &listed, 9);
        assert_eq!(page.asks(), Some(Ok("b")));
        assert_eq!(page.asks(), Some(Ok("b")), "a key that nobody took stays the next one");
        page.take();
        assert!(!page.is_last());
        assert_eq!(page.into_place().as_deref(), Some("b"));
    }

    #[test]
    fn a_listing_is_over_only_after_a_page_with_room() {
        let listed = keys(&["b", "c"]);
        for (limit, over) in [(2, false), (3, true)] {
            let mut page = KeyPage::begin(None, &listed, limit);
            while let Some(key) = page.asks() { key.unwrap(); page.take(); }
            assert_eq!(page.is_last(), over);
            page.take();
            assert_eq!(page.into_place().as_deref(), Some("c"));
        }
        assert!(KeyPage::begin(Some("a"), &[], 1).is_last());
        assert_eq!(KeyPage::begin(Some("a"), &[], 1).into_place().as_deref(), Some("a"));
    }

    #[test]
    fn a_key_that_does_not_follow_is_refused() {
        for listed in [keys(&["a"]), keys(&["\u{41}"])] {
            assert_eq!(KeyPage::begin(Some("a"), &listed, 9).asks(), Some(Err(Disorder)));
        }
        let listed = keys(&["b", "b"]);
        let mut page = KeyPage::begin(None, &listed, 9);
        page.take();
        assert_eq!(page.asks(), Some(Err(Disorder)));
    }
}
