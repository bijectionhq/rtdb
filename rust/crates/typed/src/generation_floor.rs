//! The monotone lower bound on new writes under each wrapping protection.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_value::codec::{CanonicalCodec, Committed, read_image};
use rtdb_value::framing::Framing;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::unit_digest::{GenerationUnit, PurgedGenerations};
use serde::{Deserialize, Serialize};

use crate::submit::{Mutation, Refusal};

mod stored;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum GenerationFloor {
    AtLeast(u64),
    Exhausted,
}

impl GenerationFloor {
    pub const INITIAL: Self = Self::AtLeast(0);

    pub fn after(generation: u64) -> Self {
        generation.checked_add(1).map_or(Self::Exhausted, Self::AtLeast)
    }

    pub fn including_purge(self, closed: Option<u64>) -> Self {
        closed.map_or(self, |generation| self.max(Self::after(generation)))
    }

    pub fn admits(self, generation: u64) -> bool {
        self <= Self::AtLeast(generation)
    }
}

/// The owner's current floors. Reads and snapshots share the unchanged map.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GenerationFloors(Arc<BTreeMap<[u8; 32], GenerationFloor>>);

impl GenerationFloors {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn get(&self, protection: &[u8; 32]) -> GenerationFloor {
        self.0.get(protection).copied().unwrap_or(GenerationFloor::INITIAL)
    }

    pub fn raise(&mut self, protection: [u8; 32], minimum: GenerationFloor) {
        let current = self.get(&protection);
        let raised = current.max(minimum);
        if raised != current {
            Arc::make_mut(&mut self.0).insert(protection, raised);
        }
    }

    pub fn close(&mut self, unit: GenerationUnit) {
        self.raise(unit.protection, GenerationFloor::after(unit.generation));
    }

    pub fn join(&mut self, other: &Self) {
        if self.is_empty() {
            *self = other.clone();
        } else {
            for (&protection, &minimum) in other.entries() {
                self.raise(protection, minimum);
            }
        }
    }

    /// The exact purges of the selected mutation arm, shared by judgement and the ordered fold.
    pub fn of_arm(ops: &[Mutation]) -> Self {
        let mut raised = Self::default();
        for op in ops {
            match op {
                Mutation::Erase(erase) => {
                    for unit in erase.units.iter().filter_map(|unit| GenerationUnit::from_unit(unit)) {
                        raised.close(unit);
                    }
                }
                _ => {}
            }
        }
        raised
    }

    /// Project the selected arm before joining the predecessor. Family retirement
    /// keeps the greatest closed generation per protection, including u64::MAX.
    pub fn purged(&self) -> PurgedGenerations {
        self.entries().iter().filter_map(|(&protection, &floor)| {
            let generation = match floor {
                GenerationFloor::AtLeast(minimum) => minimum.checked_sub(1)?,
                GenerationFloor::Exhausted => u64::MAX,
            };
            Some(GenerationUnit { protection, generation })
        }).collect()
    }

    /// Admit each new wrapping unit at the ordered predecessor, including the selected arm's raises.
    pub fn require(
        &self, predecessor: impl Fn(&[u8; 32]) -> GenerationFloor,
        publication: Option<LiveGenerations<'_>>, units: &std::collections::BTreeSet<Vec<u8>>, mutation: usize,
    ) -> Result<(), Refusal> {
        for unit in units.iter().filter_map(|unit| GenerationUnit::from_unit(unit)) {
            let floor = predecessor(&unit.protection).max(self.get(&unit.protection));
            if !floor.admits(unit.generation) {
                return Err(Refusal::GenerationBelowFloor { mutation, protection: unit.protection, generation: unit.generation, floor });
            }
            let published = publication.ok_or(Refusal::EvidenceUnavailable)?;
            let current = published.0.get(&unit.protection).copied();
            if current != Some(unit.generation) {
                let floor = match current {
                    Some(value) if unit.generation < value => GenerationFloor::AtLeast(value),
                    Some(_) => return Err(Refusal::EvidenceUnavailable),
                    None => GenerationFloor::Exhausted,
                };
                return Err(Refusal::GenerationBelowFloor { mutation, protection: unit.protection, generation: unit.generation, floor });
            }
        }
        Ok(())
    }

    pub fn entries(&self) -> &BTreeMap<[u8; 32], GenerationFloor> { &self.0 }
}

/// The adapter writer's sparse publication at a single sequencer receipt.
/// Only the listed generations can seal. Omitting a protection denies it.
/// This attempt evidence never contributes to a transaction's retry identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GenerationLease {
    database: [u8; 16],
    position: u64,
    before: Timestamp,
    generations: Arc<BTreeMap<[u8; 32], u64>>,
}

#[derive(Clone, Copy)]
pub struct LiveGenerations<'a>(&'a BTreeMap<[u8; 32], u64>);

impl GenerationLease {
    pub fn new(
        database: [u8; 16], position: u64, before: Timestamp, entries: impl IntoIterator<Item = GenerationUnit>,
    ) -> Option<Self> {
        if matches!(before.0, i64::MIN | i64::MAX) {
            return None;
        }
        let mut generations = BTreeMap::new();
        for unit in entries {
            if generations.insert(unit.protection, unit.generation).is_some() {
                return None;
            }
        }
        Some(Self { database, position, before, generations: Arc::new(generations) })
    }

    /// The lease's generations at the decision time `decided`, which the writer assigns at or after its round's
    /// keeper-witnessed upper bound (`rtdb_writer` `grant_witnessed`): live only while Logkeeper's "not yet" judgement holds there
    /// (`rtdb_value::lapse::before`, `logkeeper_law::witness_before`). The issuer arms `before` at a witnessed floor, so
    /// an admitted decision truly comes within one window of the issue on X-7 alone; no host clock reaches it.
    pub fn at(&self, decided: Timestamp) -> Option<LiveGenerations<'_>> {
        rtdb_value::lapse::before(self.before, decided).then_some(LiveGenerations(&self.generations))
    }

    /// Fixed receipt, exclusive Unix microseconds, then strictly ordered
    /// protection and generation pairs. All integers are big-endian.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Framing::new(&[]);
        stored::LeaseHeader { database: self.database, position: self.position, before: self.before.0 }.commit(&mut bytes);
        for (&protection, &generation) in self.generations.iter() {
            GenerationUnit { protection, generation }.commit(&mut bytes);
        }
        bytes.into_bytes()
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (stored::LeaseHeader { database, position, before }, entries) = stored::LeaseHeader::restore(bytes).ok()?;
        let (rows, rest) = entries.as_chunks::<40>();
        if !rest.is_empty() { return None; }
        let units = rows.iter().map(|row| read_image::<GenerationUnit>(row).ok()).collect::<Option<Vec<_>>>()?;
        if !units.is_sorted_by(|earlier, later| earlier.protection < later.protection) { return None; }
        Self::new(database, position, Timestamp(before), units)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn only_a_current_exact_publication_can_admit_a_new_wrapping() {
        let unit = GenerationUnit { protection: [8; 32], generation: 4 };
        let lease = GenerationLease::new([1; 16], 9, Timestamp(13), [unit]).unwrap();
        let initial = GenerationFloors::default();
        let allows = |generation, at| {
            let units = BTreeSet::from([GenerationUnit { generation, ..unit }.to_unit()]);
            initial.require(|_| GenerationFloor::INITIAL, lease.at(Timestamp(at)), &units, 0).is_ok()
        };
        assert!(allows(4, 12));
        assert!(!allows(3, 12));
        assert!(!allows(5, 12));
        assert!(!allows(4, 13));
        let unknown = [GenerationUnit { protection: [0; 32], generation: 0 }.to_unit()].into();
        assert!(initial.require(|_| GenerationFloor::INITIAL, lease.at(Timestamp(12)), &unknown, 0).is_err());
        assert!(initial.require(|_| GenerationFloor::INITIAL, None, &[unit.to_unit()].into(), 0).is_err());
        assert!(initial.require(|_| GenerationFloor::after(4), lease.at(Timestamp(12)), &[unit.to_unit()].into(), 0).is_err());
        assert!(initial.require(|_| GenerationFloor::INITIAL, None, &[b"ordinary".to_vec()].into(), 0).is_ok());
    }

    #[test]
    fn a_publication_has_one_receipt_and_one_value_per_protection() {
        let unit = GenerationUnit { protection: [7; 32], generation: 1 };
        assert!(GenerationLease::new([1; 16], 3, Timestamp(10), [unit, unit]).is_none());
        let lease = GenerationLease::new([1; 16], 3, Timestamp(10), [unit]).unwrap();
        let bytes = lease.encode();
        assert_eq!(bytes, [
            &[1; 16][..], &3_u64.to_be_bytes(), &10_i64.to_be_bytes(), &[7; 32], &1_u64.to_be_bytes(),
        ].concat());
        assert_eq!(GenerationLease::decode(&bytes), Some(lease));
        assert!(GenerationLease::decode(&[&bytes[..], &bytes[32..]].concat()).is_none(), "a protection stands once");
        assert!(GenerationLease::decode(&bytes[..bytes.len() - 1]).is_none());
        assert!(GenerationLease::decode(&[]).is_none());
    }
}
