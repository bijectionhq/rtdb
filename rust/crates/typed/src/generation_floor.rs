//! The monotone lower bound on new writes under each wrapping protection.

#[path = "generation_floor_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The step contracts and loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod generation_floor_step;
use generation_floor_step as step;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_value::codec::{CanonicalCodec, Committed, read_image};
use rtdb_value::framing::Framing;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::unit_digest::{GenerationUnit, PurgedGenerations};

use crate::submit::{Mutation, Refusal};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
pub use floor::GenerationFloor;
use floor::{Denied, floor_at};

impl GenerationFloor {
    pub const INITIAL: Self = Self::AtLeast(0);
}

/// The owner's current floors. Reads and snapshots share the unchanged map.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GenerationFloors(Arc<BTreeMap<[u8; 32], GenerationFloor>>);

impl GenerationFloors {
    pub fn is_empty(&self) -> bool { step::no_floors(self.0.len()) }

    pub fn get(&self, protection: &[u8; 32]) -> GenerationFloor {
        floor_at(&self.0, protection)
    }

    /// Readers share the map, so it is copied only where the floor rises ([`held::rises`]).
    pub fn raise(&mut self, protection: [u8; 32], minimum: GenerationFloor) {
        if held::rises(&self.0, &protection, minimum) {
            held::raise(Arc::make_mut(&mut self.0), protection, minimum);
        }
    }

    pub fn join(&mut self, other: &Self) {
        if self.is_empty() {
            *self = other.clone();
        } else if held::any_rises(&self.0, &other.0) {
            held::join(Arc::make_mut(&mut self.0), &other.0);
        }
    }

    /// The exact purges of the selected mutation arm, shared by judgement and the ordered fold.
    pub fn of_arm(ops: &[Mutation]) -> Self {
        let mut raised = BTreeMap::new();
        for op in ops {
            if let Mutation::Erase(erase) = op { held::close_named(&mut raised, &erase.units); }
        }
        Self(Arc::new(raised))
    }

    /// Project the selected arm before joining the predecessor. Family retirement
    /// keeps the greatest closed generation per protection, including u64::MAX.
    pub fn purged(&self) -> PurgedGenerations {
        self.entries().iter().filter_map(|(&protection, &floor)| {
            Some(GenerationUnit { protection, generation: floor.closed()? })
        }).collect()
    }

    /// Admit each new wrapping unit at the ordered predecessor, including the selected arm's raises.
    pub fn require(
        &self, predecessor: impl Fn(&[u8; 32]) -> GenerationFloor,
        publication: Option<LiveGenerations<'_>>, units: &std::collections::BTreeSet<Vec<u8>>, mutation: usize,
    ) -> Result<(), Refusal> {
        held::admit(&self.0, predecessor, publication.map(|live| live.0), units).map_err(|refused| match refused.why {
            Denied::Unproved => Refusal::EvidenceUnavailable,
            Denied::Below(floor) => Refusal::GenerationBelowFloor {
                mutation, protection: refused.unit.protection, generation: refused.unit.generation, floor,
            },
        })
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
        if !step::finite_cutoff(before.0) {
            return None;
        }
        let mut generations = BTreeMap::new();
        for unit in entries {
            if !step::fresh_protection(generations.insert(unit.protection, unit.generation)) {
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
        rtdb_value::lapse::before(self.before, rtdb_value::lapse::WitnessedUpper::from_decided(decided)).then_some(LiveGenerations(&self.generations))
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
        if !step::whole_units(entries.len()) { return None; }
        let mut units: Vec<GenerationUnit> = Vec::with_capacity(step::unit_count(entries.len()));
        for row in entries.chunks_exact(40) {
            let unit = read_image::<GenerationUnit>(row).ok()?;
            if !step::follows(units.last().map(|last| &last.protection), &unit.protection) { return None; }
            units.push(unit);
        }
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

    #[test]
    fn lease_order_uses_the_first_differing_protection_byte() {
        let mut left = GenerationUnit { protection: [255; 32], generation: 9 };
        let right = GenerationUnit { protection: [255; 32], generation: 0 };
        left.protection[31] = 254;
        let lease = GenerationLease::new([1; 16], 3, Timestamp(10), [right, left]).unwrap();
        let bytes = lease.encode();
        assert_eq!(GenerationLease::decode(&bytes), Some(lease));
        let reversed = [&bytes[..32], &bytes[72..], &bytes[32..72]].concat();
        assert!(GenerationLease::decode(&reversed).is_none());
    }
}
