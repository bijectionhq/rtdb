//! The row-deadline slots a handoff carries (SHARD-v2 R4, R12, SHARD-v1 V8).
//!
//! A row's deadline slot is part of the state of the place the row lies at, so it moves with the place: a split, a
//! merge and a failover that gives places to another database carry the slots of those places to the receiver's head
//! before the receiver's `Adopted`, and the receiver's state for the moved places then equals the giver's, deadline
//! slots included. A seat transfer moves a writer, not a database: its head, and the slots on it, stay where they are.
//!
//! The giver keeps what it held: it owns no moved place, and nothing reads a slot of a place its database does not own
//! (the owner of a place is resolved at the placement head, never from which database holds a slot).

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::PlaceRange;
use rtdb_fold_persisted::history::PlacedRange;
use rtdb_value::row_deadline::RowAddress;
use rtdb_value::row_deadline::Slots;
use rtdb_value::id::Place;

/// The slots of some rows, as a head holds them.
pub type DeadlineSlots = BTreeMap<RowAddress, Slots>;

/// The places one handoff moves, and how a typed row's place name is located at one: which rows' slots the handoff
/// carries.
#[derive(Clone, Debug)]
pub struct MovedPlaces {
    ranges: Vec<PlacedRange>,
    places: fn(&[u8]) -> Place,
}

impl MovedPlaces {
    /// The places `ranges` name, with typed row names located by `places`.
    pub fn new(ranges: &[PlaceRange], places: fn(&[u8]) -> Place) -> Self {
        Self { ranges: ranges.iter().map(PlacedRange::from).collect(), places }
    }

    /// Whether the handoff moves `place`.
    pub fn holds_place(&self, place: Place) -> bool { self.ranges.iter().any(|range| range.holds(place)) }

    /// Whether the handoff moves the logical place a kept-total carry lies at, named by its place bytes (R28).
    pub fn holds_carry(&self, place: &[u8]) -> bool { self.holds_place((self.places)(place)) }

    /// Whether the handoff moves the place `row` lies at.
    pub fn holds(&self, row: &RowAddress) -> bool {
        let place = super::writer::row_place_by(self.places, &row.row_key);
        self.ranges.iter().any(|range| range.holds(place))
    }
}
