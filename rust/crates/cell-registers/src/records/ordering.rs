//! How a database orders its writers, as its birth record fixes it.

use std::num::{NonZeroU64};

use serde::{Deserialize, Serialize};

/// The ordering contract that the birth of a database fixes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseOrdering {
    #[default]
    Shared,
    DedicatedFifo(ReservationLimits),
}

impl DatabaseOrdering {
    pub fn dedicated(self) -> Option<ReservationLimits> {
        match self {
            Self::Shared => None,
            Self::DedicatedFifo(limits) => Some(limits),
        }
    }
}

/// How much one dedicated database may reserve: the lease of one attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReservationLimits {
    pub attempt_lease_micros: NonZeroU64,
}
