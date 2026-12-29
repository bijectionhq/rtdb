//! The physical index (wave 46 I1, round-27 E1; `dev/architecture/index.md`).
//!
//! A committed write carries the signed entries it derives ([`IndexDelta`], keyed by [`SectionKey`]) on its
//! [`crate::live::StagedWrite`]. Applying it adds them to the head section of the live segment its rows go to, so the
//! head sections hold exactly the entries of the unflushed rows. A flush cut freezes a segment's head sections with its
//! rows and writes each beside the file it publishes for the table; a merge writes its inputs' sections, netted, beside
//! its output. Nothing derived is logged: every replica derives the same entries from the same log.
//!
//! A read at a cut ([`repaired_sections_at`]) takes every live segment's head section and the section of every live file of the
//! table, under the lineage's erase ledgers. Coverage is exact: a live file that holds a row written at or after the
//! index's generation and whose section is missing or damaged has it derived again ([`SectionDerivation`]) from the
//! file's rows and the versions they retract, and the answer is the same; there is no decline.

mod captured_owner;
pub mod sql;

use std::{collections::BTreeSet, sync::Arc};
use rtdb_index::section::SectionKey;
use rtdb_schema_vocab::index_declaration::IndexDeclaration;
use rtdb_storage_encoding::id::TableRef;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::error::{Anomaly, Result};

use crate::{head::HeadState, snapshot::Snapshot};

pub use captured_owner::CapturedOwner;
pub use rtdb_index::section::HeadSection;
pub use crate::persisted::section_read::{
    FileSection, IndexSections, NoIndexes, Repair, SectionBuildFailure, SectionCoverage, SectionDerivation, SectionFiles,
    build_live_sections, cold_sectioned, cold_unsectioned, derive, derive_section_runs, file_section, occupancy_sections_at,
    ordered_fronts_at, read_section, repaired_sections_at, section_coverage, section_files, section_missing, unsectioned,
    visit_occupancy_runs, visit_sections,
};

/// A resolved cut may be older than the held log, including a control-only position.
/// Neither the returned postings nor an owner's lease establish the historical domain.
pub fn require_read_owner(head: &HeadState, basis: rtdb_storage_encoding::coord::Cut) -> Result<()> {
    crate::catalog_image::require_single_log_meta(&head.meta)?;
    if basis.database_id() != head.cut().basis.database_id() {
        return Err(Anomaly::from_code(crate::errors::FOREIGN_BASIS, "The section cut belongs to another database"));
    }
    if basis.version() > head.cut().frontier(head.applied_version()) {
        return Err(Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The section cut exceeds the held predecessor"));
    }
    head.meta.check_retained_version(basis.version())?;
    head.check_not_undone(basis.position())
}

/// A missing leaf of a flushed table must never look like an empty run inventory.
pub fn section_snapshot<'a>(head: &'a HeadState, table: &TableRef) -> Result<&'a Snapshot> {
    if !head.unresident([table]).is_empty() { return Err(section_missing(table)); }
    Ok(head.snapshot())
}

/// The indexes a database maintains at one head, as the owner of its projections reads them there: the key of every
/// active and staged index of every table, and the derivation of their sections.
pub struct Maintained {
    pub keys: Vec<SectionKey>,
    pub derivation: Box<dyn SectionDerivation>,
    /// The SQL side-index declarations in force at the same cut, resolved with the typed definitions by the one
    /// resolution path ([`declarations_at`]): the SQL capture reads pinned owner sections with these, never the head's.
    pub declarations: Vec<IndexDeclaration>,
}

/// The SQL side-index declarations of every table of `meta` as they stood at `version` (SHARD-v2 ix-cut): the
/// table definitions in force then, whatever a later definition changed or dropped. Typed and SQL declarations are
/// resolved together at one cut ([`Maintained`]); there is no second resolution.
pub fn declarations_at(meta: &crate::history::DbHead, version: rtdb_storage_encoding::coord::Version) -> Vec<IndexDeclaration> {
    meta.tables_at_version(version).flat_map(|(_, table)| table.side_indexes.values().cloned()).collect()
}

/// The owner of a database's projections as maintenance reads it (wave 46 I1, I5): which indexes the database maintains
/// at a head, and how their sections derive. Maintenance materializes the section of every maintained index that a
/// live file lacks: a staged generation's backfill, and the repair of a section a merge could not carry.
#[async_trait::async_trait]
pub trait Projections: Send + Sync {
    /// Projection identities with an expired stage in retained history and no current or retained reader.
    async fn detached_stages(
        &self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
    ) -> Result<BTreeSet<[u8; 32]>>;

    /// The projections eligible for maintenance at the next ordered instant from this head.
    async fn maintained(
        &self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
    ) -> Result<Maintained>;
}

#[async_trait::async_trait]
impl Projections for NoIndexes {
    async fn detached_stages(
        &self, _head: &HeadState, _storage: &Arc<BufferPool>, _table: &TableRef,
    ) -> Result<BTreeSet<[u8; 32]>> {
        Ok(BTreeSet::new())
    }

    async fn maintained(
        &self, _head: &HeadState, _storage: &Arc<BufferPool>, _table: &TableRef,
    ) -> Result<Maintained> {
        Ok(Maintained { keys: Vec::new(), derivation: Box::new(NoIndexes), declarations: Vec::new() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_unit_store::unit_store::UnitStore;

    #[test]
    fn the_read_domain_precedes_even_an_empty_selection() {
        use rtdb_storage_encoding::coord::{Cut, SpaceId, Version};
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(
            SpaceId([3; 32]), crate::history::DbHead::genesis([1; 16]), &store,
            crate::catalog::PageCache::new(MemoryBudget::new(1 << 20)),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        ).with_applied_version(Version(2));
        let at = Cut::new([1; 16], 2);
        require_read_owner(&head, at).unwrap();
        assert_eq!(require_read_owner(&head, Cut::new([2; 16], 2)).unwrap_err().code, crate::errors::FOREIGN_BASIS);
        assert_eq!(require_read_owner(&head, Cut::new([1; 16], 3)).unwrap_err().code, rtdb_value::errors::BASIS_AHEAD);
        let moved = crate::test_admission::admit_retired_family(&head.meta).unwrap();
        assert!(require_read_owner(&head.clone().with_meta(Arc::new(moved)), at).is_err());
        require_read_owner(&head, at).unwrap();
    }
}
