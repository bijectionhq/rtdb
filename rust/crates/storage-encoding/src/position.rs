#[path = "position_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The prefix loop and its split establish both array bounds.")]
mod position_step;

use rtdb_value::error::{Anomaly, Result};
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
        position_step::prefix(&self.origin, self.attempt.as_bytes())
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
                    if !position_step::same_width(existing.len(), positions.len()) {
                        return Err(Anomaly::from_code(rtdb_value::errors::INVALID_BASIS, "Partition counts differ")
                            .with_context("database", name.clone().into()));
                    }
                    for (left, right) in existing.iter_mut().zip(positions) {
                        *left = TxId(position_step::later_tx(left.0, right.0));
                    }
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
        let keyed = |time: Instant| (time, (time.seconds(), time.nanos()));
        let ceiling = keyed(upper);
        Self { databases: self.databases.iter().map(|(name, times)| {
            (name.clone(), times.iter().map(|time| Some(position_step::cap(time.map(keyed), ceiling))).collect())
        }).collect() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_transaction_id_matches_version_zero() {
        assert_eq!(TxId::from_version(rtdb_value::database::Version(0)), Some(TxId::default()));
    }

    #[test]
    fn serving_prefix_joins_the_origin_and_attempt_in_wire_order() {
        let attempt = uuid::Uuid::from_bytes([7; 16]);
        let prefix = ServingPublication { origin: [3; 32], attempt }.prefix();
        assert_eq!(prefix.as_slice(), [[3u8; 32].as_slice(), attempt.as_bytes().as_slice()].concat());
    }

    #[test]
    fn a_merge_keeps_partition_maxima_and_refuses_a_missing_partition() {
        let basis = |ids| TxBasis { databases: BTreeMap::from([(String::from("a"), ids)]) };
        let one = basis(vec![TxId(3), TxId(-2)]);
        let two = basis(vec![TxId(1), TxId(-1)]);
        assert_eq!(one.merge(&two).unwrap(), basis(vec![TxId(3), TxId(-1)]));
        assert!(one.merge(&basis(vec![TxId(1)])).is_err());
    }

    #[test]
    fn a_cap_orders_nanoseconds_and_supplies_missing_times() {
        let upper = ("upper", (1, 7));
        assert_eq!(position_step::cap(None, upper), "upper");
        assert_eq!(position_step::cap(Some(("later", (1, 8))), upper), "upper");
        assert_eq!(position_step::cap(Some(("earlier", (1, 6))), upper), "earlier");
    }
}
