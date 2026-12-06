use crate::{error::{Anomaly, Result}, timestamp::Timestamp};
use crate::instant_text::Instant;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};

macro_rules! position {
    ($($name:ident: $primitive:ty),+ $(,)?) => { $(
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(pub $primitive);
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
        }
    )+ };
}

position!(TxId: i64);

/// A place on a database's version line (SHARD-v1 §1): logical. Every transaction and control record has one, a
/// transaction's id is its version, and bases, receipts and feed cursors are versions. A stream's map turns the log
/// position of a record of the stream into its version.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename = "Pos")]
pub struct Version(pub u64);

/// The name [`Version`] had while one number was both a version and a log position. Each use moves to [`Version`] or
/// [`Lsn`] as it is classified (SHARD-v1 §11 F1).
pub use self::Version as Pos;

impl Version {
    /// Converts the offset of a record in a contiguous zero-based log to its history position.
    pub fn from_zero_based_offset(offset: i64) -> Option<Self> {
        u64::try_from(offset).ok().map(|offset| Self(offset + 1))
    }
}

/// A record's place in its Logkeeper segment, as RTDB's foundation records carry it: physical. It is the number
/// Logkeeper's own `Lsn` carries, typed here for the crates below the log. A stream's map turns it into a [`Version`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Lsn(pub u64);

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

/// A v1 basis token: a version on the line of a database id (SHARD-v1 §11 F4). Its encodings keep the v1 names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename = "Basis")]
pub struct WireBasis {
    database_id: [u8; 16],
    #[serde(rename = "position")]
    version: u64,
}

impl WireBasis {
    pub const WIDTH: usize = 24;

    pub fn new(database_id: [u8; 16], version: u64) -> Self {
        Self {
            database_id,
            version,
        }
    }

    pub fn database_id(self) -> [u8; 16] {
        self.database_id
    }

    pub fn version(self) -> Version {
        Version(self.version)
    }

    /// [`Self::version`] as a bare number, the form every basis took before versions were typed.
    pub fn position(self) -> u64 {
        self.version
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..16].copy_from_slice(&self.database_id);
        bytes[16..].copy_from_slice(&self.version.to_be_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (database_id, rest) = bytes.split_first_chunk::<16>().ok_or_else(invalid_basis)?;
        let version = rest.try_into().map_err(|_| invalid_basis())?;
        Ok(Self::new(*database_id, u64::from_be_bytes(version)))
    }
}

fn invalid_basis() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-basis", "Invalid basis encoding")
}

/// Identifies the provider namespace within which object versions are meaningful.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3ObjectNamespace {
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
}

/// An observed version of a physical object. This carries no permission to erase it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhysicalObjectVersion {
    pub namespace: S3ObjectNamespace,
    /// The exact object key as stored by S3, including provider path encoding.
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

    pub fn from_prefix(prefix: &[u8]) -> Option<Self> {
        let origin: [u8; 32] = prefix.get(..32)?.try_into().ok()?;
        let attempt = uuid::Uuid::from_slice(prefix.get(32..Self::BYTES)?).ok()?;
        (attempt.is_nil() == (origin == [0; 32])).then_some(Self { origin, attempt })
    }

    pub fn prefix(self) -> [u8; Self::BYTES] {
        let mut prefix = [0; Self::BYTES];
        prefix[..32].copy_from_slice(&self.origin);
        prefix[32..].copy_from_slice(self.attempt.as_bytes());
        prefix
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalObjectPublication {
    pub namespace: S3ObjectNamespace,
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

impl PhysicalObjectPublication {
    pub fn into_version(self) -> Option<PhysicalObjectVersion> {
        match self {
            Self::Version(version) => Some(version),
            Self::Terminal(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransactionKey { pub tx_id: TxId, pub system_time: Timestamp }

impl TransactionKey {
    /// Compare keys already authenticated in the same history and partition.
    pub fn at_or_before(self, through: Self) -> bool {
        self == through || (self.tx_id < through.tx_id && self.system_time <= through.system_time)
    }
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
                        return Err(Anomaly::incorrect("xtdb.basis/invalid-basis", "Partition counts differ")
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

#[cfg(test)]
mod tests {
    use super::WireBasis;

    #[test]
    fn kernel_wire_basis_keeps_v1_encoding() {
        let database_id = [42; 16];
        let position = 0x0102_0304_0506_0708;
        let token = WireBasis::new(database_id, position);
        let expected = database_id.into_iter().chain(1..=8).collect::<Vec<_>>();
        assert_eq!(token.to_bytes().as_slice(), expected);
        assert_eq!(WireBasis::from_bytes(&expected).unwrap(), token);
        assert_eq!(token.version(), super::Version(position));
        assert_eq!(token.position(), position);
        assert!(WireBasis::from_bytes(&expected[..23]).is_err());
        assert_eq!(
            serde_json::to_value(token).unwrap(),
            serde_json::json!({"database_id": database_id, "position": position}),
        );
    }
}
