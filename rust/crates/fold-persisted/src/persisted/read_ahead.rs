//! How many pages a scan reads before it needs them.
//!
//! One page is always read, however large it is. Another one is read ahead while the window has a place and the
//! estimates of all pages in flight fit both the configured bytes and what memory has left. A page in flight holds a
//! [`PageAhead`], which is made and given back only here, so what is held is always the sum of the pages in flight. The
//! Verus area `read_ahead` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The pages of one scan that are in flight.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct ReadAhead {
    most_bytes: usize,
    pages: usize,
    bytes: usize,
}

/// The place of one page in flight, for its estimated bytes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[must_use]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PageAhead {
    bytes: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a page of `bytes` starts beside `pages` pages of `held` bytes.
pub open spec fn starts(pages: nat, held: nat, window: nat, most: nat, left: nat, bytes: nat) -> bool {
    pages < window && (pages == 0 || held + bytes <= most && held + bytes <= left)
}

/// What the pages in flight hold together.
#[verifier::opaque]
pub open spec fn total(sizes: Seq<usize>) -> nat
    decreases sizes.len(),
{
    if sizes.len() == 0 { 0 } else { total(sizes.drop_last()) + sizes.last() as nat }
}

/// The first page to end takes its own bytes from the total.
pub proof fn first_ends(sizes: Seq<usize>)
    requires sizes.len() > 0,
    ensures total(sizes) == sizes[0] as nat + total(sizes.drop_first()),
    decreases sizes.len(),
{
    reveal(total);
    let rest = sizes.drop_first();
    if sizes.len() == 1 {
        assert(sizes.drop_last() =~= Seq::<usize>::empty());
        assert(rest =~= Seq::<usize>::empty());
        assert(sizes.last() == sizes[0]);
    } else {
        first_ends(sizes.drop_last());
        assert(sizes.drop_last().drop_first() =~= rest.drop_last());
        assert(rest.last() == sizes.last());
    }
}

impl PageAhead {
    pub closed spec fn size(self) -> usize { self.bytes }
}

impl ReadAhead {
    pub closed spec fn most(self) -> usize { self.most_bytes }

    /// Exactly pages of `sizes` are in flight, the oldest one first.
    pub closed spec fn holds(self, sizes: Seq<usize>) -> bool {
        self.pages == sizes.len() && self.bytes == total(sizes)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadAhead {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.holds(Seq::empty()), out.most() == most_bytes))]
    pub(crate) fn new(most_bytes: usize) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { assert(total(Seq::<usize>::empty()) == 0) by { reveal(total); } }
        Self { most_bytes, pages: 0, bytes: 0 }
    }

    /// Whether the window has a place for another page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|sizes: Seq<usize>| #[trigger] self.holds(sizes) ==> out == (sizes.len() < window),
    ))]
    pub(crate) fn has_room(&self, window: usize) -> bool { self.pages < window }

    /// The place of a page of `bytes`, if it starts now: `left` is what memory has left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).most() == old(self).most(),
        out is None ==> *final(self) == *old(self),
        out matches Some(page) ==> page.size() == bytes,
        forall|sizes: Seq<usize>| #[trigger] old(self).holds(sizes) ==> {
            &&& out is Some <==> starts(sizes.len(), total(sizes), window as nat, old(self).most() as nat, left as nat, bytes as nat)
            &&& out is Some ==> final(self).holds(sizes.push(bytes))
        },
    ))]
    pub(crate) fn start(&mut self, window: usize, left: usize, bytes: usize) -> Option<PageAhead> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|sizes: Seq<usize>| #[trigger] self.holds(sizes) implies
                total(sizes.push(bytes)) == self.bytes + bytes && (self.pages == 0 ==> self.bytes == 0) by {
                reveal(total);
                assert(sizes.push(bytes).drop_last() =~= sizes);
            }
        }
        if self.pages >= window { return None; }
        if self.pages == 0 {
            self.pages = 1;
            self.bytes = bytes;
            return Some(PageAhead { bytes });
        }
        let most = if left < self.most_bytes { left } else { self.most_bytes };
        if self.bytes > most || bytes > most - self.bytes { return None; }
        self.pages += 1;
        self.bytes += bytes;
        Some(PageAhead { bytes })
    }

    /// Gives back the place of the page that ended.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).most() == old(self).most(),
        forall|sizes: Seq<usize>| #[trigger] old(self).holds(sizes) && sizes.len() > 0 && sizes[0] == page.size()
            ==> final(self).holds(sizes.drop_first()),
        forall|sizes: Seq<usize>| #[trigger] old(self).holds(sizes) && sizes.len() > 0 && sizes.last() == page.size()
            ==> final(self).holds(sizes.drop_last()),
    ))]
    pub(crate) fn end(&mut self, page: PageAhead) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|sizes: Seq<usize>| #[trigger] self.holds(sizes) && sizes.len() > 0 && sizes[0] == page.size()
                implies self.bytes == page.size() + total(sizes.drop_first()) by { first_ends(sizes); }
            assert forall|sizes: Seq<usize>| #[trigger] self.holds(sizes) && sizes.len() > 0 && sizes.last() == page.size()
                implies self.bytes == page.size() + total(sizes.drop_last()) by { reveal(total); }
        }
        self.pages = self.pages.saturating_sub(1);
        self.bytes = self.bytes.saturating_sub(page.bytes);
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn one_page_always_starts_and_the_next_ones_fit_both_bounds() {
        let mut ahead = ReadAhead::new(100);
        let first = ahead.start(3, 0, 500).expect("one page is always read");
        assert!(ahead.start(3, 1000, 1).is_none(), "the first page passes the bound on its own");
        ahead.end(first);
        let first = ahead.start(3, 1000, 60).unwrap();
        assert!(ahead.start(3, 1000, 41).is_none());
        assert!(ahead.start(3, 99, 40).is_none(), "memory has less left than the configuration allows");
        let second = ahead.start(3, 1000, 40).unwrap();
        let third = ahead.start(3, 1000, 0).unwrap();
        assert!(!ahead.has_room(3) && ahead.start(3, 1000, 0).is_none());
        ahead.end(first);
        assert!(ahead.start(3, 1000, 61).is_none());
        ahead.end(second);
        ahead.end(third);
        assert!(ahead.start(1, 0, usize::MAX).is_some());
    }
}
