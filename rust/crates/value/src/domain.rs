//! Dependency domains (spec/writer.allium `StructuralEpochs`): a tenant's trusted declaration, made with a table's
//! definition, that the table's rows belong to one named domain whose epoch every committed write of them advances.
//!
//! The database names no domain of its own. Its intrinsic epochs (the catalog and erasure) need no declaration; every
//! other epoch is a declared domain, and a table that declares none advances no domain. A domain is either whole, one
//! epoch, or partitioned into [`DOMAIN_BUCKETS`] buckets: a write to a partitioned domain advances the bucket of the row's
//! key and the bucket of each partition column's value in the image it writes, so a reader that depends on the rows it
//! read (by their keys) and on the rows a column value selects (negative evidence included) depends on those buckets
//! alone. Buckets are hashed, so two keys may share one: a collision only invalidates more, never less.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod declared;
#[path = "domain_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_step;
#[cfg(verus_keep_ghost)]
pub(crate) use declared::names_are_ordered;
pub use declared::{DOMAIN_BUCKETS, DomainBucket, DomainDecl, DomainName, DomainShape, MAX_DOMAIN_NAME, MAX_PARTITION_COLUMNS, PartitionValue};

use crate::error::{Anomaly, Result};
#[cfg(feature = "arrow")]
use crate::value::Value;

/// The most distinct domains a database declares.
pub const MAX_DOMAINS: usize = 64;

/// The refusal of a malformed or conflicting domain declaration.
pub const DOMAIN_INVALID: &str = "rtdb.domain/invalid";

fn invalid(message: impl crate::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::DOMAIN_INVALID, message) }

impl DomainName {
    pub fn new(name: impl crate::error::Wording) -> Result<Self> {
        domain_step::admit_name(name.worded()).map_err(|fault| invalid(fault.text()))
    }
}

impl TryFrom<String> for DomainName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> { Self::new(name) }
}

impl From<DomainName> for String {
    fn from(name: DomainName) -> Self { domain_step::owned_name(name) }
}

impl std::fmt::Display for DomainName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str(domain_step::display_name(self)) }
}

impl DomainDecl {
    /// Refuses [`DOMAIN_INVALID`] for more than [`MAX_PARTITION_COLUMNS`] partition columns or a column named twice.
    pub fn validate(&self) -> Result<()> {
        domain_step::validate_columns(self).map_err(|fault| invalid(fault.text()))
    }
}

#[cfg(feature = "arrow")]
impl DomainBucket {
    /// [`DomainBucket::of_partition`] of a stored cell. `None` for a value no partition column takes (null, or a type
    /// other than UTF-8, binary or a 64-bit integer).
    pub fn of_value(column: &str, value: &Value) -> Option<Self> { domain_step::cell_bucket(column, PartitionValue::of(value)) }
}

#[cfg(feature = "arrow")]
impl<'a> PartitionValue<'a> {
    /// The partition value of a stored cell; `None` for null or another type.
    pub fn of(value: &'a Value) -> Option<Self> {
        match value {
            Value::Utf8(text) => domain_step::text_cell(text),
            Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => domain_step::binary_cell(bytes),
            Value::I64(value) => domain_step::integer_cell(*value),
            _ => None,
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
        assert_eq!(DomainBucket::of_value("holder", &Value::FixedSizeBinary(vec![1, 2])),
            DomainBucket::of_value("holder", &Value::Binary(vec![1, 2])));
        assert_eq!(DomainBucket::of_value("holder", &Value::I64(i64::MIN)),
            DomainBucket::of_partition("holder", PartitionValue::Int64(i64::MIN)));
        assert_eq!(DomainBucket::of_value("holder", &Value::Null), None);
        assert_eq!(DomainBucket::of_value("holder", &Value::Bool(true)), None);
        assert_eq!(DomainBucket::new(63).map(DomainBucket::index), Some(63));
        assert_eq!(DomainBucket::new(64), None);
    }

    /// Epochs are stored by bucket, so the bucket of a string never changes.
    #[test]
    fn a_bucket_hashes_the_stated_string() {
        let fnv = |bytes: &[u8]| {
            let hash = bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3));
            DomainBucket::new((hash % 64) as u32)
        };
        assert_eq!(Some(DomainBucket::of_row(b"alice")), fnv(b"\0alice"));
        for (value, tail) in [
            (PartitionValue::Utf8("alice"), &b"\x01alice"[..]), (PartitionValue::Binary(&[7, 0]), &[2, 7, 0]),
            (PartitionValue::Int64(-2), &[3, 255, 255, 255, 255, 255, 255, 255, 254]),
        ] {
            assert_eq!(DomainBucket::of_partition("holder", value), fnv(&[&b"\x01\0\0\0\x06holder"[..], tail].concat()));
        }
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
        assert!(declared::DomainFault::ManyColumns.text().contains(&format!("at most {MAX_PARTITION_COLUMNS} ")));
        assert!(declared::DomainFault::Name.text().contains(&format!("1 to {MAX_DOMAIN_NAME} ")));
    }
}
