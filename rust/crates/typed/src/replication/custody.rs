//! Durable facts of a derived copy. A locator is routing information.
//! The registration key names one immutable destination birth.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type RegistrationId = [u8; 32];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    /// Registered before any payload can be published.
    Bound,
    /// A publication was observed. Never accept an empty replacement.
    Published,
    /// The exact destination produced durable terminal evidence.
    Retired { receipt: [u8; 32] },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Obligation {
    pub locator: [u8; 32],
    pub route: Vec<u8>,
    pub generation: u64,
    pub head: [u8; 32],
    pub phase: Phase,
    pub reconciled_at: Option<u64>,
}

impl Obligation {
    pub fn pending(&self) -> bool {
        !matches!(self.phase, Phase::Retired { .. }) && self.reconciled_at.is_none()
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
    /// A one-step host must also leave room for ordinary work across reopen.
    pub yield_to_host: bool,
}
