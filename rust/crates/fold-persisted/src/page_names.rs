//! Immutable page addresses and the allocator shared by the catalog and its value directories.

use rtdb_storage_encoding::{coord::SpaceId, hash::Digest, object::{ObjectName, ObjectRef}};
use rtdb_value::error::Anomaly;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

/// Bincode stores the object space, little-endian sequence and full digest inline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "(Digest, u64, Digest)", into = "(Digest, u64, Digest)")]
pub(crate) struct PageRef { pub(crate) name: ObjectName, pub(crate) digest: Digest }

impl From<(Digest, u64, Digest)> for PageRef {
    fn from((space, seq, digest): (Digest, u64, Digest)) -> Self {
        Self { name: ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes(space), seq }, digest }
    }
}

impl From<PageRef> for (Digest, u64, Digest) {
    fn from(page: PageRef) -> Self { (page.name.space.bytes(), page.name.seq, page.digest) }
}

impl From<ObjectRef> for PageRef {
    fn from(reference: ObjectRef) -> Self {
        Self { name: reference.name, digest: reference.digest }
    }
}

#[derive(Debug)]
pub(crate) struct PageLimit;

pub(crate) type PageAllocation<T> = std::result::Result<T, PageLimit>;

/// Allocates content-addressed page references within one database's object space.
pub(crate) trait PageNames {
    fn database_id(&self) -> SpaceId;
    fn rename(&mut self, digest: Digest) -> PageAllocation<PageRef>;
    fn name_bytes(&mut self, bytes: &[u8]) -> PageAllocation<PageRef>;
}

pub(crate) fn sha256(bytes: &[u8]) -> Digest { Sha256::digest(bytes).into() }

pub(crate) fn corrupt(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, message.to_string())
}
