//! Names and classes used by key custody.

use rtdb_budget::kernel::DatabaseId;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyName {
    pub domain: DatabaseId,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErasureProfile {
    Qualified,
    NoIrreversibleGuarantee,
}

/// A fork family, named by the id of the database that founded it. Its lineage key seals every keyring its publications
/// use, so every fork in it opens every object any of them shares.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LineageId(pub [u8; 16]);

/// What a unit is sealed under: object `object` of the publication keyring `keyring` in the fork family `lineage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UnitSeal {
    pub lineage: LineageId,
    pub keyring: [u8; 16],
    pub object: u16,
}

/// One publication keyring: `keyring` in the fork family `lineage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeyringId {
    pub lineage: LineageId,
    pub keyring: [u8; 16],
}

impl UnitSeal {
    /// The publication keyring this unit's object belongs to.
    pub fn ring(&self) -> KeyringId {
        KeyringId { lineage: self.lineage, keyring: self.keyring }
    }
}
