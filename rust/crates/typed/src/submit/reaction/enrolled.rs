//! When the interests of one table were enrolled, for an owner that may meet a frame ordered before its enrollment.
//!
//! An interest sees the frames after its enrollment and none up to it. `verification/verus/reaction_enrolled` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_value::{coord::Version, lawful_keys::UuidKey};
#[cfg(verus_keep_ghost)]
use rtdb_value::lawful_keys::uuids_are_ordered;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// The version of each enrollment that the caller knows. An interest that is not listed is enrolled before every frame it meets.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone))]
pub(super) struct Enrolled(BTreeMap<UuidKey, Version>);

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

impl Enrolled {
    pub closed spec fn at(self) -> Map<UuidKey, Version> { self.0@ }

    /// The map was built under the order of its keys.
    pub closed spec fn stands(self) -> bool { btree_map_inv(&self.0) }

    /// Whether `id` was enrolled at `frame` or after it.
    pub open spec fn since(self, id: UuidKey, frame: Version) -> bool {
        self.at().contains_key(id) && frame.0 <= self.at()[id].0
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Enrolled {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(), out.at() == Map::<UuidKey, Version>::empty()))]
    pub(super) fn none() -> Self { Self(BTreeMap::new()) }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures old(self).stands() ==> {
            &&& final(self).stands()
            &&& final(self).at() == old(self).at().insert(id, at)
        },
    ))]
    pub(super) fn note(&mut self, id: UuidKey, at: Version) {
        #[cfg(verus_keep_ghost)]
        proof! { uuids_are_ordered(); }
        self.0.insert(id, at);
    }

    /// Whether the frame at `frame` is ordered before the enrollment of `id`, or is its commit. Such a frame is not its to see.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.stands() ==> out == self.since(*id, frame)))]
    pub(super) fn precedes(&self, id: &UuidKey, frame: Version) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { uuids_are_ordered(); }
        match self.0.get(id) {
            Some(enrolled) => frame.0 <= enrolled.0,
            None => false,
        }
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl Default for Enrolled {
    fn default() -> Self { Self::none() }
}
