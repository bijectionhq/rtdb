use crate::error::{Anomaly, Result};
use crate::instant_text::Instant;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;
pub use key::{TransactionKey, TxId, same_tx_basis};

impl fmt::Display for TxId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

macro_rules! position {
    ($($name:ident: $primitive:ty),+ $(,)?) => { $(
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(pub $primitive);
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
        }
    )+ };
}

position!(ReplicaPosition: i64,
    StorageEpoch: i32, StorageVersion: i32);

/// Identifies the provider namespace within which object versions are meaningful.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectNamespace {
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
}

/// An observed version of a physical object. This carries no permission to erase it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhysicalObjectVersion {
    pub namespace: ObjectNamespace,
    /// The exact stored object key, including any provider path encoding.
    pub key: String,
    pub version: String,
}

/// Identifies one serving encryption attempt wherever its ciphertext is relocated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServingPublication {
    pub origin: [u8; 32],
    pub attempt: uuid::Uuid,
}

impl ServingPublication {
    pub const BYTES: usize = 48;
    pub const ARCHIVE: Self = Self { origin: [0; 32], attempt: uuid::Uuid::nil() };

    pub fn prefix(self) -> [u8; Self::BYTES] {
        let mut prefix = [0; Self::BYTES];
        prefix[..32].copy_from_slice(&self.origin);
        prefix[32..].copy_from_slice(self.attempt.as_bytes());
        prefix
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalObjectPublication {
    pub namespace: ObjectNamespace,
    pub key: String,
    pub allocation: uuid::Uuid,
    pub etag: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhysicalObjectPublication {
    Version(PhysicalObjectVersion),
    Terminal(TerminalObjectPublication),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxBasis { pub databases: BTreeMap<String, Vec<TxId>> }

impl TxBasis {
    /// Merges matching partition positions by maximum; differing partition counts are rejected.
    pub fn merge(&self, other: &Self) -> Result<Self> {
        let mut merged = self.clone();
        for (name, positions) in &other.databases {
            match merged.databases.get_mut(name) {
                None => { merged.databases.insert(name.clone(), positions.clone()); }
                Some(existing) => {
                    if existing.len() != positions.len() {
                        return Err(Anomaly::from_code(crate::errors::INVALID_BASIS, "Partition counts differ")
                            .with_context("database", name.clone().into()));
                    }
                    for (left, right) in existing.iter_mut().zip(positions) { *left = (*left).max(*right); }
                }
            }
        }
        Ok(merged)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeBasis { pub databases: BTreeMap<String, Vec<Option<Instant>>> }

impl TimeBasis {
    pub fn capped_at(&self, upper: Instant) -> Self {
        Self { databases: self.databases.iter().map(|(name, times)| {
            (name.clone(), times.iter().map(|time| Some(time.map_or(upper, |time| time.min(upper)))).collect())
        }).collect() }
    }
}
