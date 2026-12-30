//! Cell routing and the anchor at the start of a place.

#![allow(unexpected_cfgs)]

use super::number;
use rtdb_storage_encoding::id::Place;
#[cfg(verus_keep_ghost)]
use rtdb_value::big_endian::{bytes, bytes32, value32};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The row's ownership key: `Home` for a row of a table no placement places, otherwise the 64-bit cell its iid starts with.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Cell {
    Home,
    At(u64),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cell {
    /// The cell at coordinate `coordinate` of `place`; `Home` at `Home`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (place, out) {
        (Place::Home, Cell::Home) => true,
        (Place::At(prefix), Cell::At(cell)) => bytes(cell) == prefix@ + bytes32(coordinate)
            && cell == value32(prefix@) * 0x1_0000_0000 + coordinate,
        _ => false,
    }))]
    pub fn in_place(place: Place, coordinate: u32) -> Self {
        match place {
            Place::Home => Self::Home,
            Place::At(prefix) => Self::At(number::joined(prefix, coordinate)),
        }
    }

    /// The cell that routes and receipts a request anchored at `place`: the first of its cells, `Cell::Home` at `Home`
    /// (SHARD-v2 R57 §3). The anchor names the coordinator only, and a request's rows decide its participants by their own
    /// cells, so a request anchored at a split place is coordinated by the owner of its first cell and is an Xact where its
    /// rows lie with other owners.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (place, out) {
        (Place::Home, Cell::Home) => true,
        (Place::At(prefix), Cell::At(cell)) => cell == value32(prefix@) * 0x1_0000_0000,
        _ => false,
    }))]
    pub fn anchor(place: Place) -> Self { Self::in_place(place, 0) }

    /// The place this cell lies in.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (self, out) {
        (Cell::Home, Place::Home) => true,
        (Cell::At(cell), Place::At(prefix)) => prefix@ == bytes(cell).take(4),
        _ => false,
    }))]
    pub fn place(self) -> Place {
        match self {
            Self::Home => Place::Home,
            Self::At(cell) => Place::At(number::place(cell)),
        }
    }

    /// The coordinate within its place, `None` at `Home`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (self, out) {
        (Cell::Home, None) => true,
        (Cell::At(cell), Some(low)) => bytes32(low) == bytes(cell).skip(4),
        _ => false,
    }))]
    pub fn coordinate(self) -> Option<u32> {
        match self {
            Self::Home => None,
            Self::At(cell) => Some(number::coordinate(cell)),
        }
    }

    /// The 64-bit cell number, `None` at `Home`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self {
        Cell::Home => None,
        Cell::At(cell) => Some(cell),
    }))]
    pub fn number(self) -> Option<u64> {
        match self {
            Self::Home => None,
            Self::At(cell) => Some(cell),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Home)))]
    pub fn is_home(self) -> bool { matches!(self, Self::Home) }
}
