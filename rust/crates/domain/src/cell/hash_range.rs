#![allow(unexpected_cfgs)]

use rtdb_value::big_endian::word32;
#[cfg(verus_keep_ghost)]
use rtdb_value::big_endian::value32;
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A half-open window over the table's placement coordinate.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "(u32, u64)", into = "(u32, u64)")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct KeyHashRange {
    start: u32,
    end: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl KeyHashRange {
    pub closed spec fn low(self) -> int { self.start as int }

    pub closed spec fn high(self) -> int { self.end as int }

    pub open spec fn holds(self, coordinate: int) -> bool { self.low() <= coordinate < self.high() }

    /// It is not empty and lies in one place. [`Self::new`] makes no other.
    pub open spec fn stands(self) -> bool { 0 <= self.low() < self.high() <= 0x1_0000_0000 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyHashRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(range) => range.stands() && range.low() == start && range.high() == end,
        None => start >= end || end > 0x1_0000_0000,
    }))]
    pub fn new(start: u32, end: u64) -> Option<Self> {
        if u64::from(start) < end && end <= super::PLACE_CELLS { Some(Self { start, end }) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.low()))]
    pub fn start(self) -> u32 { self.start }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.high()))]
    pub fn end(self) -> u64 { self.end }

    /// Lifts these coordinates into one physical place.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.stands() ==> out.stands() && forall|cell: int| #[trigger] out.holds(cell)
            <==> self.holds(cell - value32(prefix@) * 0x1_0000_0000),
    ))]
    pub fn in_place(self, prefix: [u8; 4]) -> super::CellRange {
        let start = u64::from(word32(prefix)) * super::PLACE_CELLS;
        super::CellRange {
            start: start + u64::from(self.start),
            end: super::CellRange::narrow(u128::from(start) + u128::from(self.end)),
        }
    }

    /// Whether `coordinate` lies in the half-open window.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(coordinate as int)))]
    pub fn contains(self, coordinate: u32) -> bool { self.start <= coordinate && u64::from(coordinate) < self.end }
}

impl TryFrom<(u32, u64)> for KeyHashRange {
    type Error = &'static str;

    fn try_from((start, end): (u32, u64)) -> std::result::Result<Self, Self::Error> {
        Self::new(start, end).ok_or("The hash range is outside the placement coordinate")
    }
}

impl From<KeyHashRange> for (u32, u64) {
    fn from(range: KeyHashRange) -> Self { (range.start, range.end) }
}
