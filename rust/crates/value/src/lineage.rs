//! Database identity, root digests and register-safe names.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub type Digest = [u8; 32];

/// One database: one history, never reused, so a stale reference can only end in `Gone`. Its id is the `DbId` of its
/// head register, and the log number storage's log names it by.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct LineageDbId(pub Uuid);

impl LineageDbId {
    pub fn from_log_number(log_number: u128) -> Self {
        Self(Uuid::from_u128(log_number))
    }

    pub fn log_number(self) -> u128 {
        self.0.as_u128()
    }

    /// The simple hex form: catalog names and `rank` keys.
    pub fn hex(self) -> String {
        self.0.simple().to_string()
    }
}

impl std::fmt::Display for LineageDbId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.simple().fmt(formatter)
    }
}
