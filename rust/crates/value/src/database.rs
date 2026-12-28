//! A database identity and the logical version on its history line.
use std::fmt;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod identity;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod order;
pub use identity::{DatabaseId, Version};

impl DatabaseId {
    pub fn from_uuid(id: uuid::Uuid) -> Self { Self(id.into_bytes()) }

    pub fn uuid(self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.0) }

    pub fn from_log_number(log_number: u128) -> Self { Self(log_number.to_be_bytes()) }

    /// The simple hex form: catalog names and `rank` keys.
    pub fn hex(self) -> String { self.uuid().simple().to_string() }
}

impl fmt::Display for DatabaseId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.uuid().simple().fmt(formatter)
    }
}

impl From<uuid::Uuid> for DatabaseId {
    fn from(id: uuid::Uuid) -> Self { Self::from_uuid(id) }
}

impl From<DatabaseId> for uuid::Uuid {
    fn from(id: DatabaseId) -> Self { Self::from_bytes(id.0) }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}
