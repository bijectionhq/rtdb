//! The partition keys of the recovery witness.
//!
//! The witness reads and writes its items by them, and the policy of a cell scopes its grants to their prefixes.

use std::num::NonZeroU64;

use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;

/// The cut that a parked record holds.
#[derive(Clone, Copy)]
pub struct ParkedCut<'a> {
    pub database: Uuid,
    pub segment: u128,
    pub root: &'a [u8; 32],
    pub through: u64,
}

/// One witness item's partition key: a kind and hex-encoded components, so no component can forge another's path.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct WitnessKey(String);

impl WitnessKey {
    fn new(kind: &'static str, parts: &[&[u8]]) -> Self {
        Self(key::spell(kind, parts))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Record kinds used to scope the partner grants to one cell.
    pub const CELL: &'static str = "cell";
    pub const EXPOSURE: &'static str = "exposure";

    pub fn cell(cell: &str) -> Self {
        Self::new(Self::CELL, &[cell.as_bytes()])
    }

    pub fn buckets(cell: &str, page: u8) -> Self {
        Self::new("buckets", &[cell.as_bytes(), &[page]])
    }

    pub fn part(cell: &str, digest: [u8; 32], index: u32) -> Self {
        Self::new("part", &[cell.as_bytes(), &digest, &index.to_be_bytes()])
    }

    pub fn barrier(cell: &str, barrier: NonZeroU64) -> Self {
        Self::new("barrier", &[cell.as_bytes(), &barrier.get().to_be_bytes()])
    }

    pub fn parked(cell: &str, cut: ParkedCut<'_>) -> Self {
        Self::new("parked", &[
            cell.as_bytes(), cut.database.as_bytes(), &cut.segment.to_be_bytes(),
            cut.root, &cut.through.to_be_bytes(),
        ])
    }

    pub fn manifest(cell: &str, digest: [u8; 32]) -> Self {
        Self::new("manifest", &[cell.as_bytes(), &digest])
    }

    pub fn family_tip(domain: &str, founder: Uuid) -> Self {
        Self::new("family-tip", &[domain.as_bytes(), founder.as_bytes()])
    }

    pub fn family_revision(domain: &str, founder: Uuid, revision: u64) -> Self {
        Self::new("family", &[domain.as_bytes(), founder.as_bytes(), &revision.to_be_bytes()])
    }

    pub fn publication(domain: &str, founder: Uuid, database: Uuid, writer: NonZeroU64) -> Self {
        Self::new("publication", &[
            domain.as_bytes(), founder.as_bytes(), database.as_bytes(), &writer.get().to_be_bytes(),
        ])
    }

    pub fn tenure(domain: &str, database: Uuid, epoch: NonZeroU64, through: u64) -> Self {
        Self::new("tenure", &[domain.as_bytes(), database.as_bytes(), &epoch.get().to_be_bytes(), &through.to_be_bytes()])
    }

    /// The complete first component and its separator, so a longer cell name cannot match.
    pub fn exposure_prefix(cell: &str) -> String {
        key::spell(Self::EXPOSURE, &[cell.as_bytes(), b""])
    }

    pub fn exposure(cell: &str, operation: Uuid, source: Uuid) -> Self {
        Self::new(Self::EXPOSURE, &[cell.as_bytes(), operation.as_bytes(), source.as_bytes()])
    }
}
