//! Database identity, root digests and register-safe names.

use crate::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub type Digest = [u8; 32];

/// Byte keys selected from the parent when preparing a filtered fork.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkFilter {
    Prefix(Vec<u8>),
    Range { start: Vec<u8>, end: Option<Vec<u8>> },
}

impl ForkFilter {
    pub fn check(&self) -> Result<()> {
        if matches!(self, Self::Range { start, end: Some(end) } if end <= start) {
            return Err(Anomaly::incorrect("rtdb/fork-range", "A fork range's end must lie above its start"));
        }
        Ok(())
    }

    /// Canonical bytes of a split successor's selection in the Logkeeper head.
    pub fn split_bytes(&self) -> Result<Vec<u8>> {
        self.check()?;
        serde_json::to_vec(self).map_err(|error| Anomaly::fault("rtdb/split-filter", error.to_string()))
    }

    pub fn from_split_bytes(bytes: &[u8]) -> Result<Self> {
        let filter: Self = serde_json::from_slice(bytes)
            .map_err(|error| Anomaly::fault("rtdb/split-filter", error.to_string()))?;
        if filter.split_bytes()?.as_slice() != bytes {
            return Err(Anomaly::fault("rtdb/split-filter", "A split filter has a noncanonical encoding"));
        }
        Ok(filter)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        match self {
            Self::Prefix(prefix) => key.starts_with(prefix),
            Self::Range { start, end } => start.as_slice() <= key && end.as_deref().is_none_or(|end| key < end),
        }
    }
}

/// Maximum byte length of the opaque caller label on a database drop.
pub const MAX_DROP_CALLER_LABEL_BYTES: usize = 256;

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
