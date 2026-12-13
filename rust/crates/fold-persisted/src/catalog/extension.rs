//! The scope and projections of a runtime-owned catalog section.

use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_format::log_record::shard::PlaceRange;
use rtdb_value::{cell::CellMask, coord::{Lsn, SpaceId, Version}, error::{Anomaly, Result}, object::ObjectRef};

use super::{BoundedCatalog, ShardRoot};

/// Both identities and both publication coordinates are covered by the authenticated section.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogScope {
    pub space: SpaceId,
    pub version_line: SpaceId,
    pub through: Lsn,
    pub frontier: Version,
}

/// File masks and their pages, projected for the ordinary table and file walks.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogMasks {
    pub count: u64,
    pub pages: BTreeMap<Vec<u8>, ObjectRef>,
}

/// The runtime's checked interpretation of its catalog section.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogRefs {
    pub places: Option<Vec<PlaceRange>>,
    pub roots: Vec<ShardRoot>,
    pub pending: BTreeMap<Version, CellMask>,
    pub composed: BTreeMap<Version, Version>,
    pub masks: BTreeMap<u32, CatalogMasks>,
}

impl CatalogRefs {
    pub(crate) fn is_empty(&self) -> bool {
        self.places.is_none() && self.roots.is_empty() && self.pending.is_empty()
            && self.composed.is_empty() && self.masks.is_empty()
    }
}

pub trait CatalogExtension: Send + Sync {
    fn encode(&self, scope: CatalogScope, refs: &CatalogRefs) -> Result<Bytes>;

    fn open(&self, scope: CatalogScope, payload: &[u8]) -> Result<CatalogRefs>;

    fn publication_partition(&self, catalog: &BoundedCatalog) -> Vec<u8>;

    fn allows_local_pruning(&self, catalog: &BoundedCatalog) -> bool;
}

pub(crate) fn required_extension() -> Anomaly {
    Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, "The catalog requires an installed extension")
}

pub(super) fn retired_layout() -> Anomaly {
    Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, "The checkpoint uses a retired placed catalog layout")
}

pub(super) fn missing_admission() -> Anomaly {
    Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, "Placed catalog references require placed schema admission")
}
