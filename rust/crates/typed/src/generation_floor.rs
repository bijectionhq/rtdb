//! The monotone lower bound on new writes under each wrapping protection.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_value::unit_digest::GenerationUnit;
use serde::{Deserialize, Serialize};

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

    pub fn entries(&self) -> &BTreeMap<[u8; 32], GenerationFloor> { &self.0 }
}
