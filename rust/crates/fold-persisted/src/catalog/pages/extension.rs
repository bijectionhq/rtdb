//! The scope and projections of a runtime-owned catalog section.

use std::collections::BTreeMap;

use rtdb_format::log_record::scope::PlaceRange;
use rtdb_value::{coord::Version, error::Anomaly, object::ObjectRef};
use rtdb_domain::{cell::CellMask};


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
    pub pending: BTreeMap<Version, CellMask>,
    pub composed: BTreeMap<Version, Version>,
    pub masks: BTreeMap<u32, CatalogMasks>,
}

impl CatalogRefs {
    pub fn is_empty(&self) -> bool {
        self.places.is_none() && self.pending.is_empty()
            && self.composed.is_empty() && self.masks.is_empty()
    }
}

pub fn required_extension() -> Anomaly {
    Anomaly::from_code(rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED, "The catalog requires an installed extension")
}

pub fn retired_layout() -> Anomaly {
    Anomaly::from_code(rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED, "The checkpoint uses a retired placed catalog layout")
}

pub fn missing_admission() -> Anomaly {
    Anomaly::from_code(rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED, "Placed catalog references require placed schema admission")
}
