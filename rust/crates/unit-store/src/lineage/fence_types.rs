//! Shared fork-fence data types used by both the family fence slot and ended-database hold records.

use std::collections::BTreeSet;

use rtdb_format_keys::log_record::scope::FreezeAttempt;
use rtdb_storage_encoding::coord::Version;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// One fence instance, unique for ever: its nonce is drawn at each create and compared in full everywhere (H.12, H.17).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceIdentity {
    pub issuer: Uuid,
    pub request_id: [u8; 32],
    pub attempt: FreezeAttempt,
    pub instance: [u8; 16],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FencePhase {
    Arming,
    Capturing,
    Captured,
    Granted { v: Version },
    Publishing { mark: u64 },
}

/// The units an instance gates: a hold's subject digests, or every unit while a mask publishes (H.16.1). A digest is the one
/// under which the erase ledger closes the unit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum HeldUnits {
    Units(BTreeSet<[u8; 32]>),
    All,
    /// Every unit, for the publication of a hold's erase. It names the hold's units, because the log can be lost before the
    /// erase ledger names them, and then nothing else says what the hold covers.
    AllFor(BTreeSet<[u8; 32]>),
}

impl HeldUnits {
    /// The units of the retention hold that opened the instance.
    pub(super) fn of_hold(&self) -> Option<&BTreeSet<[u8; 32]>> {
        match self {
            Self::Units(units) | Self::AllFor(units) => Some(units),
            Self::All => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceInstance {
    pub identity: FenceIdentity,
    /// The `gating_gen` this instance's add produced (H.19 G1).
    pub added_at: u64,
    pub phase: FencePhase,
    pub held: HeldUnits,
    /// The eraser's settle-and-capture worklist only; gating follows each member's own ancestry (H.17.1, H.19 G2).
    pub subtree: Vec<Uuid>,
    /// `None` at N = 1 (H.15.8).
    pub coordinator: Option<(u32, u64)>,
    pub ticket: Option<(u64, u64)>,
}

impl FencePhase {
    /// A hold's phases; a publication is the one other.
    pub fn is_hold(&self) -> bool { !matches!(self, FencePhase::Publishing { .. }) }
}

impl FenceInstance {
    pub fn is_hold(&self) -> bool { self.phase.is_hold() }

    /// The units of the retention hold that opened it. Empty where nobody can say which they are.
    pub fn hold_units(&self) -> BTreeSet<[u8; 32]> { self.held.of_hold().cloned().unwrap_or_default() }
}
