//! The lowest generation of one protection that a new write may name, and the judgement of a write that names one.
//!
//! A purge of a generation closes it and all before it. `verification/verus/generation_floor` mounts this file. Its laws say
//! that a purged generation is never admitted again, whatever else is joined to the floor.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use rtdb_value::byte_order_keys::arrays_are_ordered;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// `Exhausted` lies past the last generation: a purge of that one leaves none to write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum GenerationFloor {
    AtLeast(u64),
    Exhausted,
}

/// Why a write that names a generation is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Denied {
    /// Nothing current says that the generation is the published one. A later publication may.
    Unproved,
    /// The generation is below this floor, and stays so.
    Below(GenerationFloor),
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq;

impl GenerationFloor {
    /// The first generation that a write may name.
    pub open spec fn first(self) -> int {
        match self {
            GenerationFloor::AtLeast(minimum) => minimum as int,
            GenerationFloor::Exhausted => u64::MAX + 1,
        }
    }
}

/// The first generation that a purge of `closed` leaves open.
pub open spec fn past(closed: Option<u64>) -> int {
    match closed {
        Some(generation) => generation + 1,
        None => 0,
    }
}

pub open spec fn later_of(a: int, b: int) -> int { if a < b { b } else { a } }

/// The floor that a map says of `protection`. A protection that it does not list has every generation open.
pub open spec fn floor_of(floors: Map<[u8; 32], GenerationFloor>, protection: [u8; 32]) -> GenerationFloor {
    if floors.contains_key(protection) { floors[protection] } else { GenerationFloor::AtLeast(0) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl GenerationFloor {
    /// The floor that a purge of `generation` leaves.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.first() == generation + 1))]
    pub fn after(generation: u64) -> Self {
        if generation == u64::MAX { Self::Exhausted } else { Self::AtLeast(generation + 1) }
    }

    /// The higher of two floors.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.first() == later_of(self.first(), other.first())))]
    pub fn later(self, other: Self) -> Self {
        match (self, other) {
            (Self::AtLeast(mine), Self::AtLeast(theirs)) => if mine < theirs { other } else { self },
            (Self::Exhausted, _) => self,
            (_, Self::Exhausted) => other,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.first() == later_of(self.first(), past(closed))))]
    pub fn including_purge(self, closed: Option<u64>) -> Self {
        match closed {
            Some(generation) => self.later(Self::after(generation)),
            None => self,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.first() <= generation)))]
    pub(super) fn admits(self, generation: u64) -> bool {
        match self {
            Self::AtLeast(minimum) => minimum <= generation,
            Self::Exhausted => false,
        }
    }

    /// The floor to store where `minimum` is higher than this one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.first() < minimum.first(),
        out matches Some(raised) ==> raised == minimum,
    ))]
    pub(super) fn raised_to(self, minimum: Self) -> Option<Self> {
        let higher = match (self, minimum) {
            (Self::AtLeast(held), Self::AtLeast(asked)) => held < asked,
            (Self::AtLeast(_), Self::Exhausted) => true,
            (Self::Exhausted, _) => false,
        };
        if higher { Some(minimum) } else { None }
    }

    /// The last generation that is closed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures past(out) == self.first()))]
    pub(super) fn closed(self) -> Option<u64> {
        match self {
            Self::AtLeast(0) => None,
            Self::AtLeast(minimum) => Some(minimum - 1),
            Self::Exhausted => Some(u64::MAX),
        }
    }
}

/// The floor of `protection` in `floors`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures btree_map_inv(floors) ==> out == floor_of(floors@, *protection)))]
pub(super) fn floor_at(floors: &BTreeMap<[u8; 32], GenerationFloor>, protection: &[u8; 32]) -> GenerationFloor {
    #[cfg(verus_keep_ghost)]
    proof! { arrays_are_ordered::<32>(); }
    match floors.get(protection) {
        Some(floor) => *floor,
        None => GenerationFloor::AtLeast(0),
    }
}

/// Judges a write that names `generation` over `floor`. `published` is what the live publication says of the protection:
/// nothing without a live publication, and `Some(None)` where one omits it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> floor.first() <= generation && published == Some(Some(generation)),
    out matches Err(Denied::Below(told)) ==> generation < told.first(),
    out == Err::<(), Denied>(Denied::Unproved) <==> {
        &&& floor.first() <= generation
        &&& published matches Some(current) ==> current matches Some(value) && value < generation
    },
    floor.first() > generation ==> out == Err::<(), Denied>(Denied::Below(floor)),
))]
pub(super) fn judge(generation: u64, floor: GenerationFloor, published: Option<Option<u64>>) -> Result<(), Denied> {
    if !floor.admits(generation) { return Err(Denied::Below(floor)); }
    match published {
        None => Err(Denied::Unproved),
        Some(None) => Err(Denied::Below(GenerationFloor::Exhausted)),
        Some(Some(value)) => {
            if value == generation {
                Ok(())
            } else if generation < value {
                Err(Denied::Below(GenerationFloor::AtLeast(value)))
            } else {
                Err(Denied::Unproved)
            }
        }
    }
}
