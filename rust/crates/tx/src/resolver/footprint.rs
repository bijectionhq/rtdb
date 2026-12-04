use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
};

use rtdb_columnar::MemoryReservation;
use rtdb_types::{Anomaly, EntityId, Iid, OwnedRelation, Result, Timestamp};
use rtdb_format::PlacedAttempt;
use rtdb_fold::{OwnedWorld, WorldClockMode};

/// What an open transaction has reached beyond its own rows: the owned worlds it read or publishes, the timed
/// readings it overlays on them, and the bounded-period rows it has already written once.
#[derive(Default)]
pub(super) struct Footprint {
    worlds: BTreeMap<Iid, (OwnedWorld, Arc<MemoryReservation>)>,
    timed_overlays: BTreeMap<Iid, Timestamp>,
    bounded_period_writes: BTreeMap<(OwnedRelation, EntityId), Arc<MemoryReservation>>,
}

impl Footprint {
    /// Reaches `world` as read at the transaction's cut, keeping the memory its record holds.
    pub(super) fn reach(&mut self, world: Iid, record: (OwnedWorld, Arc<MemoryReservation>)) {
        self.worlds.insert(world, record);
    }

    pub(super) fn world(&self, world: Iid) -> Option<&OwnedWorld> {
        self.worlds.get(&world).map(|(record, _)| record)
    }

    pub(super) fn reaches_no_world(&self) -> bool { self.worlds.is_empty() }

    pub(super) fn world_count(&self) -> usize { self.worlds.len() }

    /// Whether the transaction reached `world` at `pin`.
    pub(super) fn holds_at(&self, world: Iid, pin: Iid) -> bool {
        self.world(world).is_some_and(|record| record.pin == pin)
    }

    pub(super) fn holds_proposal(&self, world: Iid) -> bool {
        self.world(world).is_some_and(|record| record.mode == WorldClockMode::Proposal)
    }

    /// Whether dropping `world` drops a proposal: true too for a world the transaction never reached.
    pub(super) fn drops_proposal(&self, world: Iid) -> bool {
        self.world(world).is_none_or(|record| record.mode == WorldClockMode::Proposal)
    }

    /// Whether `world` is a retained world the transaction reached at the pin its release names, if it names one.
    pub(super) fn releases_retained(&self, world: Iid, pin: Option<Iid>) -> bool {
        self.world(world).is_some_and(|record| {
            record.mode == WorldClockMode::Retained && pin.is_none_or(|pin| pin == record.pin)
        })
    }

    /// Whether a purge check of a relation in `world` at `pin` is witnessed; a check that moves the local frontier
    /// needs a writable world.
    pub(super) fn witnesses_purge(&self, world: Option<Iid>, pin: Iid, moves_local_frontier: bool) -> bool {
        world.and_then(|world| self.world(world))
            .is_some_and(|record| record.pin == pin && (!moves_local_frontier || record.mode.is_writable()))
    }

    pub(super) fn overlay_reading(&self, world: Iid) -> Option<Timestamp> {
        self.timed_overlays.get(&world).copied()
    }

    pub(super) fn overlay_at(&mut self, world: Iid, reading: Timestamp) {
        self.timed_overlays.insert(world, reading);
    }

    /// Records the one period a transaction may assert for a complete bounded-period key, charging `reserve` for it.
    pub(super) fn claim_bounded_period(
        &mut self, key: (OwnedRelation, EntityId), reserve: impl FnOnce() -> Result<Arc<MemoryReservation>>,
    ) -> Result<()> {
        match self.bounded_period_writes.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(reserve()?);
                Ok(())
            }
            Entry::Occupied(_) => Err(Anomaly::incorrect(
                "rtdb.owned/repeated-period",
                "One ordered transaction may assert one period per complete bounded-period key",
            )),
        }
    }

    #[cfg(test)]
    pub(super) fn world_mut(&mut self, world: Iid) -> Option<&mut OwnedWorld> {
        self.worlds.get_mut(&world).map(|(record, _)| record)
    }
}

/// The attempt an open transaction resolves as: its placed attempt and the decision-clock slot it was given.
/// The resolver is its one writer: it sets both when it opens the transaction, and sets `clock_slot` again before
/// `finish_source` once the transaction has committed.
#[derive(Default)]
pub(super) struct Attempt {
    pub(super) placed: Option<PlacedAttempt>,
    pub(super) clock_slot: Option<crate::OwnedClockSlot>,
}
