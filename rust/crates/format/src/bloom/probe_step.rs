//! How a Bloom filter marks a value and looks for one.
//!
//! A value marks one place for each of its probes, and it is looked for at the same places. No place is ever unmarked. So a
//! filter answers no only for a value that nobody added, which is why an erase by unit may leave a file unread
//! (`rtdb_catalog`'s `SegmentUnits`). `verification/verus/dated_file` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub open spec fn checks<F: Fn(u32) -> bool>(is_marked: F, holds: spec_fn(u32) -> bool) -> bool {
        &&& forall|place: u32| #[trigger] is_marked.requires((place,))
        &&& forall|place: u32, out: bool| #[trigger] is_marked.ensures((place,), out) ==> out == holds(place)
    }
}

/// How many places a filter has.
pub const PLACES: u32 = 4_194_304;

/// The place that probe `probe` of a value asks for.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out < PLACES))]
fn place(hash1: i32, hash2: i32, probe: i32) -> u32 { hash1.wrapping_add(hash2.wrapping_mul(probe)) as u32 % PLACES }

/// The places of a value with these two hashes. Each one is a place of the filter: a join filter indexes its dense words by
/// them, and a bulk insert sorts them by the digits below [`PLACES`] only.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures forall|i: int| 0 <= i < 5 ==> #[trigger] out@[i] < PLACES))]
pub fn hashes(hash1: i32, hash2: i32) -> [u32; 5] {
    [place(hash1, hash2, 0), place(hash1, hash2, 1), place(hash1, hash2, 2), place(hash1, hash2, 3), place(hash1, hash2, 4)]
}

/// Steps through the `K` probe places to mark in a filter.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub struct MarkStep<const K: usize> {
    index: usize,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl<const K: usize> MarkStep<K> {
        pub closed spec fn done(self) -> int { self.index as int }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<const K: usize> MarkStep<K> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.done() == 0))]
    pub fn new() -> Self { Self { index: 0 } }

    /// The next probe place to mark, or `None` once every place of `places` has been yielded.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(self).done() <= K,
        ensures
            out matches Some(place) ==> old(self).done() < K && final(self).done() == old(self).done() + 1
                && place == places[old(self).done()],
            out is None ==> old(self).done() == K && final(self).done() == K,
    ))]
    pub fn next_place(&mut self, places: &[u32; K]) -> Option<u32> {
        if self.index < K {
            let place = places[self.index];
            self.index += 1;
            Some(place)
        } else {
            None
        }
    }
}

/// Whether every place of `places` is marked.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|place: u32| #[trigger] is_marked.requires((place,)),
    ensures forall|holds: spec_fn(u32) -> bool| #[trigger] checks(is_marked, holds) ==>
        (out <==> forall|i: int| 0 <= i < K ==> holds(#[trigger] places[i])),
))]
pub fn all_marked<F: Fn(u32) -> bool, const K: usize>(is_marked: F, places: &[u32; K]) -> bool {
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= K,
            forall|place: u32| #[trigger] is_marked.requires((place,)),
            forall|holds: spec_fn(u32) -> bool| #[trigger] checks(is_marked, holds) ==>
                forall|j: int| 0 <= j < i ==> holds(#[trigger] places[j]),
        decreases K - i,
    ))]
    while i < K {
        if !is_marked(places[i]) { return false; }
        i += 1;
    }
    true
}
