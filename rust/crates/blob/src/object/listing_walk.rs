//! A walk over every page of one listing, as a value.
//!
//! The walk knows where the next page begins, or that it is over. It is over only where the provider named no further page:
//! an empty page that names one goes on, and so does a page that a limit cut. A place that the provider gives twice is refused,
//! so no page is read again and the walk ends. The caller only reads:
//!
//! ```ignore
//! let mut walk = ListingWalk::begin();
//! while let Some(after) = walk.asks() {
//!     let page = store.list_page(&prefix, after, limit).await?;
//!     walk.advance(page.next, Some(&prefix))?;
//!     // Take `page.entries`.
//! }
//! ```
//!
//! Once `asks` gives `None`, the pages were the whole listing. A caller that leaves the loop before knows only what it saw.
//! `verification/verus/whole_walk` mounts this file.
#![allow(unexpected_cfgs)]

use super::listing::{ListContinuation, ListingCursors};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

enum Place {
    Start,
    After(ListContinuation),
    Ended,
}

pub struct ListingWalk {
    cursors: ListingCursors,
    place: Place,
}

/// The provider named an empty place or one that the walk was at before, or gave a page after the last one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Astray;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn text_of(next: Option<ListContinuation>) -> Option<Seq<char>> {
    match next {
        Some(token) => Some(token.text()),
        None => None,
    }
}

impl ListingWalk {
    pub closed spec fn valid(&self) -> bool { self.cursors.valid() }

    /// Every place that the provider has named in this walk.
    pub closed spec fn used(&self) -> Set<Seq<char>> { self.cursors.tokens() }

    pub closed spec fn ended(&self) -> bool { self.place is Ended }

    /// Where the next page begins. `None` is the start, or nowhere once the walk has ended.
    pub closed spec fn after(&self) -> Option<Seq<char>> {
        match self.place {
            Place::After(token) => Some(token.text()),
            _ => None,
        }
    }

    /// The provider may name `next` now.
    pub open spec fn admits(&self, next: Option<ListContinuation>) -> bool {
        !self.ended() && (next matches Some(token) ==> token.text().len() > 0 && !self.used().contains(token.text()))
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ListingWalk {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.valid(), !out.ended(), out.after() is None, out.used() == Set::<Seq<char>>::empty(),
    ))]
    pub fn begin() -> Self { Self { cursors: ListingCursors::default(), place: Place::Start } }

    /// A walk over what follows `from`, the place that an earlier walk kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> (from matches Some(token) ==> token.text().len() > 0),
            out matches Ok(walk) ==> walk.valid() && !walk.ended() && walk.after() == text_of(from)
                && (from matches Some(token) ==> walk.used().contains(token.text())),
    ))]
    pub fn resume(from: Option<ListContinuation>) -> Result<Self, Astray> {
        let mut walk = Self::begin();
        if from.is_some() && walk.take(from).is_err() { return Err(Astray); }
        Ok(walk)
    }

    /// The place to ask for a page from, where `Some(None)` is the start. `None` says that the last page was taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> self.ended(),
            out matches Some(None) ==> self.after() is None,
            out matches Some(Some(token)) ==> self.after() == Some(token.text()),
    ))]
    pub fn asks(&self) -> Option<Option<&ListContinuation>> {
        match &self.place {
            Place::Start => Some(None),
            Place::After(token) => Some(Some(token)),
            Place::Ended => None,
        }
    }

    /// Takes what the page at [`asks`](Self::asks) says of the next one. A refusal leaves the walk where it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            out is Ok <==> old(self).admits(next),
            out is Ok ==> final(self).ended() == (next is None) && final(self).after() == text_of(next),
            out is Err ==> final(self).ended() == old(self).ended() && final(self).after() == old(self).after(),
            final(self).used() == match next {
                Some(token) if out is Ok => old(self).used().insert(token.text()),
                _ => old(self).used(),
            },
    ))]
    pub fn take(&mut self, next: Option<ListContinuation>) -> Result<(), Astray> {
        if let Place::Ended = &self.place { return Err(Astray); }
        if !self.cursors.accept(next.as_ref()) { return Err(Astray); }
        self.place = match next {
            Some(token) => Place::After(token),
            None => Place::Ended,
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(text: &str) -> Option<ListContinuation> { Some(ListContinuation::new(text)) }

    #[test]
    fn a_walk_ends_only_where_the_provider_names_no_further_page() {
        let mut walk = ListingWalk::begin();
        assert_eq!(walk.asks(), Some(None));
        walk.take(token("a")).unwrap();
        assert_eq!(walk.asks().unwrap().unwrap().as_str(), "a");
        walk.take(None).unwrap();
        assert_eq!(walk.asks(), None);
        assert_eq!(walk.take(None), Err(Astray));
        let late = walk.take(token("b"));
        assert_eq!(late.as_ref().err().copied(), Some(Astray));
        assert_eq!(walk.asks(), None);
    }

    #[test]
    fn a_place_that_comes_again_is_refused_and_keeps_the_walk_where_it_was() {
        let mut walk = ListingWalk::begin();
        for place in ["a", "b"] { walk.take(token(place)).unwrap(); }
        for place in ["a", "b", ""] { assert_eq!(walk.take(token(place)), Err(Astray)); }
        assert_eq!(walk.asks().unwrap().unwrap().as_str(), "b");
        walk.take(token("c")).unwrap();
    }

    #[test]
    fn a_resumed_walk_goes_on_and_does_not_come_back() {
        let mut walk = ListingWalk::resume(token("m")).unwrap();
        assert_eq!(walk.asks().unwrap().unwrap().as_str(), "m");
        assert_eq!(walk.take(token("m")), Err(Astray));
        assert!(ListingWalk::resume(token("")).is_err());
        assert_eq!(ListingWalk::resume(None).unwrap().asks(), Some(None));
    }
}
