//! Database identity shared by storage and the control plane: [`LineageDbId`], the id of one database's history, its root
//! digests, and the rule a database name must meet.
//!
//! The name lifecycle that lived here (the intent states and the idempotent step plan over the P4 name item) is gone:
//! every lifecycle event is now one seal on the database's head register plus create-only and CAS writes on the
//! registers around it (IDEAL draft 4, SPEC r4 §3.3), which `rtdb_cell::lifecycle` runs.

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub type Digest = [u8; 32];

/// A fork ancestor, and the position through which this database id's history is the ancestor's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ancestor {
    pub database_id: [u8; 16],
    pub forked_at: u64,
}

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

/// A database name: non-empty, at most 255 bytes, no control characters, and no `#` or `/`, which register keys
/// use as separators.
pub fn validate_deployment_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) || name.contains('#') || name.contains('/') {
        return Err(Anomaly::incorrect("rtdb.multi/configuration", "Invalid deployment name"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_refuse_register_separators() {
        assert!(validate_deployment_name("orders").is_ok());
        for name in ["", "a/b", "a#b", "a\nb"] {
            assert!(validate_deployment_name(name).is_err(), "{name:?}");
        }
    }
}
