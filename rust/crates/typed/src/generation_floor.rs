//! The monotone lower bound on new writes under each wrapping protection.

use std::{collections::BTreeMap, sync::Arc};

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

    pub fn entries(&self) -> &BTreeMap<[u8; 32], GenerationFloor> { &self.0 }
}

/// Only exact generations named by the selected arm's erases reach other members' floors.
pub fn purged_generations(ops: &[Mutation]) -> PurgedGenerations {
    ops.iter().filter_map(|op| match op {
        Mutation::Erase(erase) => Some(erase.units.iter()),
        _ => None,
    }).flatten().filter_map(|unit| GenerationUnit::from_unit(unit)).collect()
}
