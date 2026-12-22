//! What a walk over a family has read so far, by database.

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

/// Active: the last reading of each visited database, and whom each list of births names.
#[derive(Debug, Default)]
pub struct Readings {
    ids: BTreeMap<Uuid, usize>,
    members: Vec<Uuid>,
    readings: Vec<Reading>,
    named: BTreeSet<(usize, Uuid)>,
    rounds: usize,
}

impl Readings {
    pub fn contains(&self, member: Uuid) -> bool { self.ids.contains_key(&member) }

    pub fn len(&self) -> usize { self.members.len() }

    pub fn is_empty(&self) -> bool { self.members.is_empty() }

    /// Records `member`, or replaces its reading. `children` are those its list names. One that the walk never visits may be
    /// left out.
    pub fn record(&mut self, member: Uuid, reading: Reading, children: impl IntoIterator<Item = Uuid>) {
        let id = *self.ids.entry(member).or_insert(self.members.len());
        match self.readings.get_mut(id) {
            Some(last) => *last = reading,
            None => {
                self.members.push(member);
                self.readings.push(reading);
            }
        }
        self.named.extend(children.into_iter().map(|child| (id, child)));
    }

    /// Records that the births of a visited `member` were listed again.
    pub(crate) fn relist<T>(&mut self, member: Uuid, births: &Dated<T>, children: impl IntoIterator<Item = Uuid>) {
        if let Some(&reading) = self.ids.get(&member).and_then(|&id| self.readings.get(id)) {
            self.record(member, Reading { list: births.since(), listed: births.answered(), ..reading }, children);
        }
    }

    /// What a walk that reads as it goes does once nobody is left to visit. A walk asks here, so that it ends.
    pub fn next_round(&mut self) -> Result<Again<Uuid>, StillChanging> {
        let again = self.again();
        if let Again::List(due) | Again::Read(due) = &again {
            if let (true, Some(&database)) = (self.rounds >= MAX_ROUNDS, due.first()) { return Err(StillChanging { database }); }
            self.rounds += 1;
        }
        Ok(again)
    }

    /// What the readings so far ask for ([`reading_order::again`]). It names each database once.
    pub(crate) fn again(&self) -> Again<Uuid> {
        let named: Vec<_> = self.named.iter()
            .filter_map(|&(owner, child)| self.ids.get(&child).map(|&child| Named { owner, child })).collect();
        let members = |due: Vec<usize>| {
            due.into_iter().collect::<BTreeSet<_>>().into_iter().map(|id| self.members[id]).collect()
        };
        match reading_order::again(&self.readings, &named) {
            Again::Settled => Again::Settled,
            Again::List(due) => Again::List(members(due)),
            Again::Read(due) => Again::Read(members(due)),
        }
    }
}
