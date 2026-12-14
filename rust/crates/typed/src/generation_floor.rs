//! The monotone lower bound on new writes under each wrapping protection.

use std::{collections::BTreeMap, sync::{Arc, RwLock}, time::Instant};

use rtdb_value::unit_digest::{GenerationUnit, PurgedGenerations};
use serde::{Deserialize, Serialize};

use crate::submit::{Mutation, Refusal};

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

    /// The raises of the selected mutation arm, shared by judgement and the ordered fold.
    pub fn of_arm(ops: &[Mutation]) -> Self {
        let mut raised = Self::default();
        for op in ops {
            match op {
                Mutation::RaiseGenerationFloor { protection, minimum } => raised.raise(*protection, GenerationFloor::AtLeast(*minimum)),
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

    /// Admit each new wrapping unit at the ordered predecessor, including the selected arm's raises.
    pub fn require(
        &self, predecessor: impl Fn(&[u8; 32]) -> GenerationFloor, units: &std::collections::BTreeSet<Vec<u8>>, mutation: usize,
    ) -> Result<(), Refusal> {
        for unit in units.iter().filter_map(|unit| GenerationUnit::from_unit(unit)) {
            let floor = predecessor(&unit.protection).max(self.get(&unit.protection));
            if !floor.admits(unit.generation) {
                return Err(Refusal::GenerationBelowFloor { mutation, protection: unit.protection, generation: unit.generation, floor });
            }
        }
        Ok(())
    }

    /// Admit each new wrapping unit at the ordered predecessor, including the
    /// selected arm's raises and any active sequencer floor lease.
    pub fn require_leased(
        &self,
        predecessor: impl Fn(&[u8; 32]) -> GenerationFloor,
        lease: Option<&GenerationFloorLeaseHolder>,
        now: Instant,
        units: &std::collections::BTreeSet<Vec<u8>>,
        mutation: usize,
    ) -> Result<(), Refusal> {
        for unit in units.iter().filter_map(|unit| GenerationUnit::from_unit(unit)) {
            let leased = match lease {
                Some(holder) => holder.floor(now, &unit.protection).map_err(|LeaseExpired| Refusal::EvidenceUnavailable)?,
                None => None,
            };
            let mut floor = predecessor(&unit.protection).max(self.get(&unit.protection));
            if let Some(leased) = leased {
                floor = floor.max(leased);
            }
            if !floor.admits(unit.generation) {
                return Err(Refusal::GenerationBelowFloor { mutation, protection: unit.protection, generation: unit.generation, floor });
            }
        }
        Ok(())
    }

    pub fn entries(&self) -> &BTreeMap<[u8; 32], GenerationFloor> { &self.0 }
}

/// The sequencer-published generation floor lease has expired on the local
/// monotonic clock; no sealed put may be admitted until a fresher lease is
/// installed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseExpired;

/// A lease-bounded generation floor table published by the custody sequencer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GenerationFloorLease {
    pub epoch: u64,
    pub floors: GenerationFloors,
    pub expires_at: Instant,
}

impl GenerationFloorLease {
    pub fn is_current(&self, now: Instant) -> bool {
        now <= self.expires_at
    }

    pub fn floor(&self, now: Instant, protection: &[u8; 32]) -> Result<GenerationFloor, LeaseExpired> {
        if !self.is_current(now) {
            return Err(LeaseExpired);
        }
        Ok(self.floors.get(protection))
    }
}

/// Passive monitor holding the latest sequencer-certified generation floor
/// lease for one Store writer.
#[derive(Debug, Default)]
pub struct GenerationFloorLeaseHolder {
    current: RwLock<Option<GenerationFloorLease>>,
}

impl GenerationFloorLeaseHolder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Install `lease` monotonically by sequencer epoch.
    ///
    /// A lower epoch is ignored. A higher epoch replaces the floor table and
    /// expiry. An equal epoch extends `expires_at` if it matches the held
    /// floor table and extends the deadline.
    pub fn install(&self, lease: GenerationFloorLease) {
        let mut guard = self.current.write().expect("generation floor lease lock");
        match guard.as_mut() {
            None => *guard = Some(lease),
            Some(held) if lease.epoch > held.epoch => *held = lease,
            Some(held) if lease.epoch == held.epoch && lease.floors == held.floors && lease.expires_at > held.expires_at => {
                held.expires_at = lease.expires_at;
            }
            Some(_) => {}
        }
    }

    /// Return the leased floor for `protection` at `now`, `Ok(None)` when no
    /// lease is configured, or `Err(LeaseExpired)` when the installed lease
    /// has expired.
    pub fn floor(&self, now: Instant, protection: &[u8; 32]) -> Result<Option<GenerationFloor>, LeaseExpired> {
        let guard = self.current.read().expect("generation floor lease lock");
        let Some(held) = guard.as_ref() else {
            return Ok(None);
        };
        held.floor(now, protection).map(Some)
    }

    pub fn snapshot(&self) -> Option<GenerationFloorLease> {
        self.current.read().expect("generation floor lease lock").clone()
    }
}

/// Only exact generations named by the selected arm's erases reach other members' floors.
pub fn purged_generations(ops: &[Mutation]) -> PurgedGenerations {
    ops.iter().filter_map(|op| match op {
        Mutation::Erase(erase) => Some(erase.units.iter()),
        _ => None,
    }).flatten().filter_map(|unit| GenerationUnit::from_unit(unit)).collect()
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, time::Duration};

    use super::*;

    #[test]
    fn lease_holder_enforces_epoch_monotonicity_and_expiry() {
        let now = Instant::now();
        let protection = [7u8; 32];
        let mut floors = GenerationFloors::default();
        floors.raise(protection, GenerationFloor::AtLeast(3));

        let holder = GenerationFloorLeaseHolder::new();
        assert_eq!(holder.floor(now, &protection), Ok(None));

        holder.install(GenerationFloorLease { epoch: 2, floors: floors.clone(), expires_at: now + Duration::from_secs(10) });
        assert_eq!(holder.floor(now, &protection), Ok(Some(GenerationFloor::AtLeast(3))));
        assert_eq!(holder.floor(now + Duration::from_secs(11), &protection), Err(LeaseExpired));

        // Lower epoch cannot downgrade or extend the lease.
        holder.install(GenerationFloorLease { epoch: 1, floors: GenerationFloors::default(), expires_at: now + Duration::from_secs(60) });
        assert_eq!(holder.floor(now, &protection), Ok(Some(GenerationFloor::AtLeast(3))));

        // Higher epoch raises to Exhausted.
        let mut closed = GenerationFloors::default();
        closed.raise(protection, GenerationFloor::Exhausted);
        holder.install(GenerationFloorLease { epoch: 3, floors: closed, expires_at: now + Duration::from_secs(20) });
        assert_eq!(holder.floor(now, &protection), Ok(Some(GenerationFloor::Exhausted)));

        let unit = GenerationUnit { protection, generation: 9 }.into_unit();
        let units = BTreeSet::from([unit]);
        let arm = GenerationFloors::default();
        assert_eq!(
            arm.require_leased(|_| GenerationFloor::INITIAL, Some(&holder), now, &units, 0),
            Err(Refusal::GenerationBelowFloor { mutation: 0, protection, generation: 9, floor: GenerationFloor::Exhausted }),
        );
        assert_eq!(
            arm.require_leased(|_| GenerationFloor::INITIAL, Some(&holder), now + Duration::from_secs(25), &units, 0),
            Err(Refusal::EvidenceUnavailable),
        );
    }
}
