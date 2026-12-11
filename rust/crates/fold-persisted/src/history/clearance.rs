//! Owner-local Total clearance at the same cut as the rows that maintain it.

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_index::{section::SectionKey, total::clearance::{ClearanceIndex, ClearanceSection}};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::DbHead;

#[derive(Clone, Debug, Default)]
pub(crate) struct TotalClearance {
    placement: u64,
    index: ClearanceIndex,
}

impl DbHead {
    pub fn total_clearance(&self) -> &ClearanceIndex {
        static EMPTY: std::sync::OnceLock<ClearanceIndex> = std::sync::OnceLock::new();
        let held = &self.index.total_clearance;
        if held.placement == self.shard_placement().version() { &held.index } else { EMPTY.get_or_init(Default::default) }
    }

    pub fn install_total_clearance(&mut self, key: SectionKey, section: ClearanceSection) {
        self.total_clearance_mut().install(key, section);
    }

    pub fn total_clearance_mut(&mut self) -> &mut ClearanceIndex {
        let placement = self.shard_placement().version();
        let held = &mut self.index_mut().total_clearance;
        if held.placement != placement {
            *held = TotalClearance { placement, index: ClearanceIndex::default() };
        }
        &mut held.index
    }

    /// Apply exact and whole-entity versions and unit attachments through their update indexes.
    pub(crate) fn mask_total_clearance(&self, erasures: &LineageErasures) -> Result<ClearanceIndex> {
        let mut next = self.total_clearance().clone();
        if erasures.is_empty() { return Ok(next); }
        for unit in erasures.closed_units() { next.close_unit(&unit)?; }
        for key in self.total_clearance().keys() {
            let Some(masks) = erasures.table(&key.table) else { continue };
            let section = next.section_mut(key.clone());
            for (iid, _) in masks.marks() {
                section.mask_entity(iid.0, |version| {
                    masks.erases(iid, Timestamp(version.system_from), version.version, version.ordinal)
                })?;
            }
            for (iid, version, _) in masks.exact() {
                section.mask_entity(iid.0, |held| {
                    (held.system_from, held.version, held.ordinal) == (version.time.0, version.version, version.ordinal)
                })?;
            }
        }
        Ok(next)
    }
}
