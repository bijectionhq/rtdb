use std::collections::BTreeSet;

use crate::id::EntityId;
use sha2::{Digest, Sha256};

/// The domain-separated SHA-256 of an erased unit: what the marker row, the erase's global record and every shard's
/// ledger name a closed unit by, so no store keeps a plaintext unit once the erase is purged. One shape for every
/// carrier of an erased-unit list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitDigest(pub [u8; 32]);

impl UnitDigest {
    /// The digest of `unit`.
    pub fn of(unit: &[u8]) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.erased-unit.v1\0");
        digest.update(unit);
        Self(digest.finalize().into())
    }

    /// The digest a marker row id names, `None` for an id that is no digest.
    pub fn of_marker_id(id: &EntityId) -> Option<Self> {
        match id {
            EntityId::Binary(bytes) => <[u8; 32]>::try_from(bytes.as_slice()).ok().map(Self),
            _ => None,
        }
    }
}

/// The units a protected staged payload carries: never empty, so a custody record of such a payload cannot be constructed
/// without naming at least one unit (SHARD-v2 R53, R37). An erase's purge receipt holds only on payloads whose units
/// intersect the erase's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtectedUnits(BTreeSet<UnitDigest>);

impl ProtectedUnits {
    /// `units` as protected units, `None` for the empty set.
    pub fn new(units: BTreeSet<UnitDigest>) -> Option<Self> {
        if units.is_empty() { None } else { Some(Self(units)) }
    }

    pub fn units(&self) -> &BTreeSet<UnitDigest> { &self.0 }

    /// Whether any of these units is in `closed`.
    pub fn intersects(&self, closed: &BTreeSet<UnitDigest>) -> bool { !self.0.is_disjoint(closed) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protected_units_are_never_empty_and_intersect_only_their_own() {
        assert!(ProtectedUnits::new(BTreeSet::new()).is_none(), "custody without units cannot be constructed");
        let carried = ProtectedUnits::new(BTreeSet::from([UnitDigest::of(b"a")])).unwrap();
        assert!(carried.intersects(&BTreeSet::from([UnitDigest::of(b"a"), UnitDigest::of(b"b")])));
        assert!(!carried.intersects(&BTreeSet::from([UnitDigest::of(b"b")])));
    }
}
