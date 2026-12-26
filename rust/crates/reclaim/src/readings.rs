//! What a walk over a family has read so far, by database.

#[path = "readings_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod readings_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::Dated;
use uuid::Uuid;

use crate::reading_order::{self, Again, Named, Reading};

/// The most rounds of one walk. A family at rest settles within a few, and each birth or end while the walk reads can ask for
/// more, so without a bound a family that never rests would keep a walk going for ever, and nobody would be told.
pub const MAX_ROUNDS: usize = 256;

/// The walk was asked to read `database` again after its last round.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StillChanging {
    pub database: Uuid,
}

/// Who shares an object of the walk with a database, by the birth catalog between them. One that was read already may be named
/// whatever the catalog says.
#[derive(Clone, Debug, Default)]
pub struct Relatives {
    /// The owner of the catalog that the database was born on.
    pub parent: Option<Uuid>,
    pub children: Vec<Uuid>,
}

/// Active: the databases that a walk found, with the last reading of each and the births between them.
#[derive(Debug, Default)]
pub struct Readings {
    /// The place of each database in `members` and `readings`.
    ids: BTreeMap<Uuid, usize>,
    members: Vec<Uuid>,
    /// `None` until the database is read.
    readings: Vec<Option<Reading>>,
    /// The owner and the child of each birth.
    births: BTreeSet<(usize, usize)>,
    /// The places that [`Self::unread`] did not hand out yet.
    pending: Vec<usize>,
    read: usize,
    rounds: usize,
}

impl Readings {
    /// A walk that visits `starts` and everyone whom their births lead to.
    pub fn of(starts: impl IntoIterator<Item = Uuid>) -> Self {
        let mut readings = Self::default();
        for start in starts { readings.place(start); }
        readings
    }

    /// Whether `member` was read.
    pub fn contains(&self, member: Uuid) -> bool { readings_step::visited(self.reading(member)) }

    /// How many databases were read.
    pub fn len(&self) -> usize { self.read }

    pub fn is_empty(&self) -> bool { readings_step::empty(self.read) }

    fn reading(&self, member: Uuid) -> Option<Reading> { self.ids.get(&member).and_then(|&id| readings_step::lookup(self.readings.get(id).copied())) }

    fn place(&mut self, database: Uuid) -> usize {
        *self.ids.entry(database).or_insert_with(|| {
            let id = self.members.len();
            self.members.push(database);
            self.readings.push(None);
            self.pending.push(id);
            id
        })
    }

    /// The next database to read for the first time. A walk needs no list of its own: whom it forgot, [`Self::next_round`]
    /// still names.
    pub fn unread(&mut self) -> Option<Uuid> {
        while let Some(id) = self.pending.pop() {
            if let Some(member) = readings_step::pending(self.readings.get(id), self.members.get(id).copied()) {
                return Some(member);
            }
        }
        None
    }

    /// Records `member`, or replaces its reading. `relatives` were read with the births of `reading`.
    pub fn record(&mut self, member: Uuid, reading: Reading, relatives: Relatives) {
        let id = self.place(member);
        if let Some(slot) = self.readings.get_mut(id) {
            self.read = readings_step::recorded(self.read, slot.replace(reading).is_none());
        }
        if let Some(parent) = relatives.parent {
            let owner = self.place(parent);
            self.births.insert(readings_step::birth(id, owner, readings_step::Relative::Parent));
        }
        for child in relatives.children {
            let child = self.place(child);
            self.births.insert(readings_step::birth(id, child, readings_step::Relative::Child));
        }
    }

    /// Records that the births of a visited `member` were listed again.
    pub(crate) fn relist(&mut self, member: Uuid, relatives: Dated<Relatives>) {
        if let Some(reading) = self.reading(member) {
            let reading = Reading { list: relatives.since(), listed: relatives.answered(), ..reading };
            self.record(member, reading, relatives.into_value());
        }
    }

    /// What a walk that reads as it goes does once nobody is left to visit. A walk asks here, so that it ends.
    pub fn next_round(&mut self) -> Result<Again<Uuid>, StillChanging> {
        let again = self.again();
        if let Again::List(due) | Again::Read(due) = &again {
            if let Some(database) = readings_step::unsettled(self.rounds, MAX_ROUNDS, due.first().copied()) {
                return Err(StillChanging { database });
            }
            self.rounds = readings_step::next_round_count(self.rounds);
        }
        Ok(again)
    }

    /// What the readings so far ask for ([`reading_order::onward`]). It names each database once.
    pub(crate) fn again(&self) -> Again<Uuid> {
        let named: Vec<_> = self.births.iter().map(|&(owner, child)| Named { owner, child }).collect();
        let members = |due: Vec<usize>| {
            due.into_iter().collect::<BTreeSet<_>>().into_iter().filter_map(|id| self.members.get(id).copied()).collect()
        };
        match reading_order::onward(&self.readings, &named) {
            Again::Settled => Again::Settled,
            Again::Visit(due) => Again::Visit(members(due)),
            Again::List(due) => Again::List(members(due)),
            Again::Read(due) => Again::Read(members(due)),
        }
    }
}
