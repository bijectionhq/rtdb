//! The storage domain: what one key home, one pair of key buckets and one set of object grants belong to.

use std::fmt;

use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod name_step;

pub const STORAGE_DOMAIN: Code = Code::new("rtdb.crypt/storage-domain", Kind::Incorrect(IncorrectKind::Invalid));

/// The unit of object and key isolation. One KMS key, one pair of key buckets
/// and the pool task roles' grants are scoped to it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StorageDomain(String);

impl StorageDomain {
    /// 1 to 63 bytes of `[a-z0-9-]`, so the name is safe in object keys,
    /// encryption contexts and IAM conditions.
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        if name_step::names_domain(name.as_bytes()) {
            Ok(Self(name))
        } else {
            Err(Anomaly::from_code(
                STORAGE_DOMAIN,
                "A storage domain name is 1 to 63 bytes of lowercase letters, digits and '-'",
            ))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StorageDomain {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}
