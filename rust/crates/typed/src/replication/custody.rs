//! Durable facts of a derived copy. Locators route work. Only an exact
//! observed successor can settle a publication, including after a restart.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod custody_step;
use custody_step::{self as step, Stage};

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
        step::is_pending(self.stage(), self.reconciled_at.is_some())
    }

    fn stage(&self) -> Stage {
        match self.phase {
            Phase::Bound => Stage::Bound,
            Phase::Prepared { was_empty, .. } => Stage::Prepared { was_empty },
            Phase::Published => Stage::Published,
            Phase::Retired { .. } => Stage::Retired,
        }
    }

    /// Whether `head` is the prepared successor. `None` where nothing is prepared.
    fn names_successor(&self, head: [u8; 32]) -> Option<bool> {
        match self.phase {
            Phase::Prepared { successor, .. } => Some(successor == head),
            Phase::Bound | Phase::Published | Phase::Retired { .. } => None,
        }
    }

    /// The observed birth is the lookup key. Never infer continuity from
    /// the size of a revision number or the presence of a path.
    pub fn accepts(&self, generation: u64, head: [u8; 32], populated: bool) -> bool {
        let current = step::is_current(self.generation == generation, self.head == head);
        let follows = step::follows(self.generation, generation);
        step::accepted(
            current, step::may_stand(self.stage(), populated),
            step::succeeds(populated, follows, self.names_successor(head)),
        )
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
