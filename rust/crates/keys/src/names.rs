//! Names and classes used by key custody.

use rtdb_storage_encoding::coord::SpaceId;
use serde::{Deserialize, Serialize};

pub use rtdb_domain::key_home::{DOMAIN_CONTEXT, directory};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyName {
    pub series: KeySeries,
    pub space: SpaceId,
    pub generation: u64,
}

/// What the generations of a space protect. Each has a path of its own in the key buckets, so a grant can name one alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum KeySeries {
    /// The token keys of a database.
    Tokens,
    /// The keys of a database's recovery buckets.
    RecoveryBuckets,
}

impl KeyName {
    /// Generation `generation` of the token keys in `space`.
    pub const fn token(space: SpaceId, generation: u64) -> Self { Self { series: KeySeries::Tokens, space, generation } }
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
