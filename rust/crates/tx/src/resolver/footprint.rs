use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::MemoryReservation;
use rtdb_types::{EntityId, Iid, OwnedRelation, OwnedWorld, PlacedAttempt, Timestamp};

/// What an open transaction has reached beyond its own rows: the owned worlds it read or publishes, the timed
/// readings it overlays on them, and the bounded-period rows it has already written once.
#[derive(Default)]
pub(super) struct Footprint {
    pub(super) worlds: BTreeMap<Iid, (OwnedWorld, Arc<MemoryReservation>)>,
    pub(super) timed_overlays: BTreeMap<Iid, Timestamp>,
    pub(super) bounded_period_writes: BTreeMap<(OwnedRelation, EntityId), Arc<MemoryReservation>>,
}

/// The attempt an open transaction resolves as: its placed attempt and the decision-clock slot it was given.
#[derive(Default)]
pub(super) struct Attempt {
    pub(super) placed: Option<PlacedAttempt>,
    pub(super) clock_slot: Option<crate::OwnedClockSlot>,
}
