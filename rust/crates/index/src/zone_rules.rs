//! Which sections a read may pass over by what their entries have in common.
//!
//! A zone map holds one bit for each place that an entry of its section lies at, and the valid time that its entries
//! span. A read passes over the section only where no entry of it can count: the map takes every entry, and an entry whose
//! place or time is not known counts everywhere. The Verus area is `index_zone`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Compact per-[`Section`](crate::section::Section) summary enabling O(1) skipping of unreadable or out-of-window index sections.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SectionZoneMap {
    pub place_bloom_or_bitset: u64,
    pub min_valid_from: i64,
    pub max_valid_to: i64,
    pub is_empty: bool,
    pub has_unplaced_entry: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An entry as a zone map sees it: the bit of its place and its slice of valid time, as far as its key names them.
pub ghost struct Zoned {
    pub place: Option<u64>,
    pub slice: Option<(i64, i64)>,
}

/// The entry can count for a reader with these bits, in this window.
pub open spec fn counts(entry: Zoned, clearance: Option<u64>, window: Option<(i64, i64)>) -> bool {
    &&& match (clearance, entry.place) {
        (Some(mask), Some(bit)) => mask & bit != 0,
        _ => true,
    }
    &&& match (window, entry.slice) {
        (Some(window), Some(slice)) => exists|v: int| window.0 <= v < window.1 && slice.0 <= v < #[trigger] within(slice.1 as int, v),
        (Some(window), None) => window.0 < window.1,
        _ => true,
    }
}

/// The end of a slice, named together with an instant.
pub open spec fn within(end: int, v: int) -> int { end }

impl SectionZoneMap {
    /// The map took this entry.
    pub open spec fn holds(self, entry: Zoned) -> bool {
        &&& !self.is_empty
        &&& match entry.place {
            Some(bit) => self.place_bloom_or_bitset & bit == bit,
            None => self.has_unplaced_entry,
        }
        &&& match entry.slice {
            Some(slice) => self.min_valid_from <= slice.0 && slice.1 <= self.max_valid_to,
            None => self.min_valid_from == i64::MIN && self.max_valid_to == i64::MAX,
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SectionZoneMap {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|entry: Zoned| !#[trigger] out.holds(entry)))]
    pub fn empty() -> Self {
        Self {
            place_bloom_or_bitset: 0,
            min_valid_from: i64::MAX,
            max_valid_to: i64::MIN,
            is_empty: true,
            has_unplaced_entry: false,
        }
    }

    /// Takes an entry by the bit of its place and by its slice. An entry without one of them keeps its section in every read
    /// that asks for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.holds(Zoned { place, slice }),
            forall|entry: Zoned| self.holds(entry) ==> #[trigger] out.holds(entry),
    ))]
    pub fn with(self, place: Option<u64>, slice: Option<(i64, i64)>) -> Self {
        let bits = self.place_bloom_or_bitset;
        #[cfg(verus_keep_ghost)]
        proof! {
            if place is Some {
                let bit = place->0;
                assert((bits | bit) & bit == bit) by (bit_vector);
                assert forall|other: u64| bits & other == other implies #[trigger] ((bits | bit) & other) == other by {
                    assert(bits & other == other ==> (bits | bit) & other == other) by (bit_vector);
                }
            }
        }
        let (from, to) = match slice {
            Some((from, to)) => (from, to),
            None => (i64::MIN, i64::MAX),
        };
        Self {
            place_bloom_or_bitset: match place { Some(bit) => bits | bit, None => bits },
            min_valid_from: if from < self.min_valid_from { from } else { self.min_valid_from },
            max_valid_to: if self.max_valid_to < to { to } else { self.max_valid_to },
            is_empty: false,
            has_unplaced_entry: self.has_unplaced_entry || place.is_none(),
        }
    }

    /// Whether an entry of the section can count for a reader with these bits, in the half-open window. Where this says no,
    /// none does.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|entry: Zoned| self.holds(entry) && #[trigger] counts(entry, clearance, window) ==> out,
    ))]
    pub fn may_count(self, clearance: Option<u64>, window: Option<(i64, i64)>) -> bool {
        if self.is_empty { return false; }
        if let Some((from, to)) = window {
            if from >= to || self.min_valid_from >= to || from >= self.max_valid_to { return false; }
        }
        if let Some(mask) = clearance {
            let bits = self.place_bloom_or_bitset;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|bit: u64| bits & bit == bit && bits & mask == 0 implies #[trigger] (mask & bit) == 0 by {
                    assert(bits & bit == bit && bits & mask == 0 ==> mask & bit == 0) by (bit_vector);
                }
            }
            if !self.has_unplaced_entry && (bits & mask) == 0 { return false; }
        }
        true
    }
}
