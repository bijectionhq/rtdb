//! Which of the places that a probe looks for stand in the containers of a serialized bitmap.
//!
//! The high half of a place names its container and the low half its value there. [`PlaceWalk`] takes the containers one
//! after another, each under a greater key than the one before it, and keeps for each place whether some container held
//! it. So a probe answers no only where a place stands in none of them. `verification/verus/run_container` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
pub trait Holding {}
#[cfg(not(verus_keep_ghost))]
impl Holding for super::container::Stored<'_> {}

#[cfg(verus_keep_ghost)]
verus! {
    pub trait Holding {
        spec fn has(&self, low: u16) -> bool;
    }
}

/// The low values under one key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Container: Holding {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(low)))]
    fn contains(&self, low: u16) -> bool;
}

pub struct PlaceWalk<'a, const K: usize> {
    places: &'a [u32; K],
    found: [bool; K],
    last: Option<u16>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the container under `key` holds `place`.
pub open spec fn stands<C: Holding>(place: u32, key: u16, container: &C) -> bool {
    (place >> 16u32) as u16 == key && container.has(place as u16)
}

impl<const K: usize> PlaceWalk<'_, K> {
    pub closed spec fn sought(self) -> Seq<u32> { self.places@ }

    pub closed spec fn met(self, at: int) -> bool { self.found@[at] }

    pub closed spec fn latest(self) -> Option<u16> { self.last }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, const K: usize> PlaceWalk<'a, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.sought() == places@, out.latest() is None, forall|i: int| 0 <= i < K ==> !#[trigger] out.met(i),
    ))]
    pub fn over(places: &'a [u32; K]) -> Self { Self { places, found: [false; K], last: None } }

    /// Takes the container under `key`. `false` where the key does not exceed the one before it, and then nothing changes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).sought() == old(self).sought(),
        out == (old(self).latest() matches Some(last) ==> last < key),
        !out ==> *final(self) == *old(self),
        out ==> final(self).latest() == Some(key),
        out ==> forall|i: int| 0 <= i < K ==> #[trigger] final(self).met(i)
            == (old(self).met(i) || stands(old(self).sought()[i], key, container)),
    ))]
    pub fn take<C: Container>(&mut self, key: u16, container: &C) -> bool {
        if let Some(last) = self.last {
            if last >= key { return false; }
        }
        let places = self.places;
        let mut found = self.found;
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= K, places@ == old(self).sought(),
                forall|j: int| 0 <= j < i ==> #[trigger] found@[j]
                    == (old(self).met(j) || stands(places@[j], key, container)),
                forall|j: int| i <= j < K ==> #[trigger] found@[j] == old(self).met(j),
            decreases K - i,
        ))]
        while i < K {
            let place = places[i];
            if (place >> 16) as u16 == key && container.contains(place as u16) { found[i] = true; }
            i += 1;
        }
        self.found = found;
        self.last = Some(key);
        true
    }

    /// Whether every place was found.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> forall|i: int| 0 <= i < K ==> #[trigger] self.met(i)))]
    pub fn all(&self) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant i <= K, forall|j: int| 0 <= j < i ==> #[trigger] self.met(j),
            decreases K - i,
        ))]
        while i < K {
            if !self.found[i] {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!self.met(i as int)); }
                return false;
            }
            i += 1;
        }
        true
    }
}
