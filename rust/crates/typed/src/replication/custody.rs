//! Durable facts of a derived copy. Locators route work. Only an exact
//! observed successor can settle a publication, including after a restart.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type RegistrationId = [u8; 32];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Bound,
    Prepared { operation: [u8; 32], successor: [u8; 32], was_empty: bool },
    Published,
    Retired { receipt: [u8; 32] },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Obligation {
    pub locator: [u8; 32],
    pub route: Vec<u8>,
    pub generation: u64,
    pub head: [u8; 32],
    pub phase: Phase,
    pub reconciled_at: Option<u64>,
    /// Host-defined cursor. It is never evidence of completion.
    pub progress: Vec<u8>,
}

impl Obligation {
    pub fn pending(&self) -> bool {
        match self.phase {
            Phase::Bound | Phase::Retired { .. } => false,
            Phase::Prepared { .. } => true,
            Phase::Published => self.reconciled_at.is_none(),
        }
    }

    /// The observed birth is the lookup key. Never infer continuity from
    /// the size of a revision number or the presence of a path.
    pub fn accepts(&self, generation: u64, head: [u8; 32], populated: bool) -> bool {
        if self.generation == generation && self.head == head {
            return match self.phase {
                Phase::Bound => !populated,
                Phase::Prepared { was_empty, .. } => populated != was_empty,
                Phase::Published | Phase::Retired { .. } => populated,
            };
        }
        populated && self.generation.checked_add(1) == Some(generation)
            && matches!(self.phase, Phase::Prepared { successor, .. } if successor == head)
    }
}

#[derive(Serialize, Deserialize)]
pub struct Inventory {
    pub database: [u8; 16],
    pub writer: [u8; 32],
    pub incarnation: [u8; 16],
    pub coverage: [u8; 32],
    pub entries: BTreeMap<RegistrationId, Obligation>,
    pub after: Option<RegistrationId>,
}
