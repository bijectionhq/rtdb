//! Dependency domains (spec/writer.allium `StructuralEpochs`): a tenant's trusted declaration, made with a table's
//! definition, that the table's rows belong to one named domain whose epoch every committed write of them advances.
//!
//! The database names no domain of its own. Its intrinsic epochs (the catalog and erasure) need no declaration; every
//! other epoch is a declared domain, and a table that declares none advances no domain. A domain is either whole, one
//! epoch, or partitioned into [`DOMAIN_BUCKETS`] buckets: a write to a partitioned domain advances the bucket of the row's
//! key and the bucket of each partition column's value in the image it writes, so a reader that depends on the rows it
//! read (by their keys) and on the rows a column value selects (negative evidence included) depends on those buckets
//! alone. Buckets are hashed, so two keys may share one: a collision only invalidates more, never less.

use serde::{Deserialize, Serialize};

use crate::error::{Anomaly, Result};
#[cfg(feature = "arrow")]
use crate::value::Value;

/// The number of buckets of a partitioned domain.
pub const DOMAIN_BUCKETS: usize = 64;

/// The most distinct domains a database declares.
pub const MAX_DOMAINS: usize = 64;

/// The most bytes of a domain name.
pub const MAX_DOMAIN_NAME: usize = 64;

/// The most partition columns of one table's declaration.
pub const MAX_PARTITION_COLUMNS: usize = 4;

/// The refusal of a malformed or conflicting domain declaration.
pub const DOMAIN_INVALID: &str = "rtdb.domain/invalid";

const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_PRIME: u64 = 0x0000_0100_0000_01b3;

fn invalid(message: impl crate::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::DOMAIN_INVALID, message) }

/// A domain's name: 1 to [`MAX_DOMAIN_NAME`] bytes of `[a-z0-9_.-]`, starting with a lowercase letter.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DomainName(String);

impl DomainName {
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let well_formed = (1..=MAX_DOMAIN_NAME).contains(&name.len())
            && name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && name.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'.' | b'-'));
        if !well_formed {
            return Err(invalid(format!("A domain name is 1 to {MAX_DOMAIN_NAME} bytes of [a-z0-9_.-] starting with a letter")));
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for DomainName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> { Self::new(name) }
}

impl From<DomainName> for String {
    fn from(name: DomainName) -> Self { name.0 }
}

impl std::fmt::Display for DomainName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str(&self.0) }
}

/// The shape of a domain: one epoch, or [`DOMAIN_BUCKETS`] bucket epochs. Every table declaring one domain declares it
/// with one shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DomainShape {
    Whole,
    Partitioned,
}

/// A table's declaration of the domain its rows belong to, fixed with its definition.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DomainDecl {
    pub name: DomainName,
    /// `None`: the domain is whole. `Some(columns)`: it is partitioned, each write advancing the bucket of its row's key
    /// and of each of these columns' values in the image it writes; the columns may be empty (by key alone).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<Vec<String>>,
}

impl DomainDecl {
    pub fn shape(&self) -> DomainShape {
        if self.partition.is_some() { DomainShape::Partitioned } else { DomainShape::Whole }
    }

    /// The partition columns, none for a whole domain.
    pub fn partition_columns(&self) -> &[String] { self.partition.as_deref().unwrap_or_default() }

    /// Refuses [`DOMAIN_INVALID`] for more than [`MAX_PARTITION_COLUMNS`] partition columns or a column named twice.
    pub fn validate(&self) -> Result<()> {
        let columns = self.partition_columns();
        if columns.len() > MAX_PARTITION_COLUMNS {
            return Err(invalid(format!("A domain partitions by at most {MAX_PARTITION_COLUMNS} columns")));
        }
        if columns.iter().collect::<std::collections::BTreeSet<_>>().len() != columns.len() {
            return Err(invalid("A domain partitions by each column at most once"));
        }
        Ok(())
    }
}

/// One bucket of a partitioned domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DomainBucket(u8);

impl DomainBucket {
    /// The bucket numbered `index`, when it is below [`DOMAIN_BUCKETS`].
    pub fn new(index: u32) -> Option<Self> {
        u8::try_from(index).ok().filter(|index| usize::from(*index) < DOMAIN_BUCKETS).map(Self)
    }

    pub fn index(self) -> usize { usize::from(self.0) }

    pub fn number(self) -> u8 { self.0 }

    /// The bucket of the row whose key is `key`: 64-bit FNV-1a of `0x00 ‖ key`, modulo [`DOMAIN_BUCKETS`].
    pub fn of_row(key: &[u8]) -> Self { Self::hash([&[0u8][..], key]) }

    /// The bucket of the value `value` of the partition column `column`: 64-bit FNV-1a of
    /// `0x01 ‖ len(column) as u32 BE ‖ column ‖ tag ‖ bytes`, modulo [`DOMAIN_BUCKETS`], where `tag ‖ bytes` is
    /// [`PartitionValue::encoding`]. `None` for a value no partition column takes (null, or a type other than UTF-8,
    /// binary or a 64-bit integer).
    #[cfg(feature = "arrow")]
    pub fn of_value(column: &str, value: &Value) -> Option<Self> { Self::of_partition(column, PartitionValue::of(value)?) }

    /// [`DomainBucket::of_value`] over an already admitted partition value.
    pub fn of_partition(column: &str, value: PartitionValue<'_>) -> Option<Self> {
        let (tag, bytes) = value.encoding();
        let length = u32::try_from(column.len()).ok()?.to_be_bytes();
        Some(Self::hash([&[1u8][..], &length, column.as_bytes(), &[tag], &bytes]))
    }

    fn hash<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> Self {
        let hash = parts.into_iter().flatten()
            .fold(FNV1A_OFFSET_BASIS, |hash, byte| (hash ^ u64::from(*byte)).wrapping_mul(FNV1A_PRIME));
        Self((hash % DOMAIN_BUCKETS as u64) as u8)
    }
}

/// A partition column's value as its bucket hashes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionValue<'a> {
    Utf8(&'a str),
    Binary(&'a [u8]),
    Int64(i64),
}

impl<'a> PartitionValue<'a> {
    /// The partition value of a stored cell; `None` for null or another type.
    #[cfg(feature = "arrow")]
    pub fn of(value: &'a Value) -> Option<Self> {
        match value {
            Value::Utf8(text) => Some(Self::Utf8(text)),
            Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => Some(Self::Binary(bytes)),
            Value::I64(value) => Some(Self::Int64(*value)),
            _ => None,
        }
    }

    /// Its tag and bytes: `1` and the UTF-8 bytes, `2` and the bytes, or `3` and the big-endian integer.
    pub fn encoding(self) -> (u8, Vec<u8>) {
        match self {
            Self::Utf8(text) => (1, text.as_bytes().to_vec()),
            Self::Binary(bytes) => (2, bytes.to_vec()),
            Self::Int64(value) => (3, value.to_be_bytes().to_vec()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_bounded_identifiers() {
        assert!(DomainName::new("grants").is_ok());
        assert!(DomainName::new("bijection.control-2").is_ok());
        for bad in ["", "Grants", "1grants", "gr ants", &"g".repeat(MAX_DOMAIN_NAME + 1)] {
            assert!(DomainName::new(bad).is_err(), "{bad:?}");
        }
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn rows_and_column_values_hash_into_separate_inputs() {
        assert_eq!(DomainBucket::of_row(b"alice"), DomainBucket::of_row(b"alice"));
        assert_eq!(DomainBucket::of_value("holder", &Value::Utf8("alice".into())),
            DomainBucket::of_value("holder", &Value::Utf8("alice".into())));
        assert_eq!(DomainBucket::of_value("holder", &Value::Null), None);
        assert_eq!(DomainBucket::of_value("holder", &Value::Bool(true)), None);
        assert_eq!(DomainBucket::new(63).map(DomainBucket::index), Some(63));
        assert_eq!(DomainBucket::new(64), None);
    }

    #[test]
    fn declarations_bound_their_partition() {
        let decl = |columns: &[&str]| DomainDecl {
            name: DomainName::new("grants").unwrap(), partition: Some(columns.iter().map(|c| (*c).to_owned()).collect()),
        };
        assert!(decl(&["holder"]).validate().is_ok());
        assert!(decl(&["holder", "holder"]).validate().is_err());
        assert!(decl(&["a", "b", "c", "d", "e"]).validate().is_err());
        assert_eq!(decl(&[]).shape(), DomainShape::Partitioned);
    }
}
