//! The section schemas, snapshot fold and root obligations installed for a database.

use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{Entry, admission::SchemaInventory};
use rtdb_value::{coord::{Lsn, Version}, error::Result, object::ObjectRef, schema::Schema, timestamp::Timestamp};

use crate::{catalog::{AnchorTable, BoundedCatalog, placed, roots::base_inventory}, history::{AnchorAttempts, DbHead, HeadDecisions, OwnerDatabases, PlacedArm}};

/// The authenticated marker and cut of a restore that has just folded.
#[derive(Clone, Copy)]
pub struct HeadRestore {
    pub marker: Version,
    pub cap: Version,
    pub cap_time: Timestamp,
    pub home_position: Option<Lsn>,
}

/// An independent log whose listed catalog contributes to an erase's coverage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErasureCatalogRoot {
    pub database: uuid::Uuid,
    pub root: ObjectRef,
    pub through: Lsn,
}

/// The installed runtime's indexed lineage effects for a composed loss successor.
#[async_trait::async_trait]
pub trait SuccessorLineage: Send + Sync {
    async fn register_retirements(
        &self, store: &rtdb_unit_store::unit_store::UnitStore, lost: uuid::Uuid, successor: uuid::Uuid,
        cut: Version, owners: std::collections::BTreeSet<uuid::Uuid>,
    ) -> Result<()>;

    async fn retired_members(
        &self, store: &rtdb_unit_store::unit_store::UnitStore, successor: uuid::Uuid, lost: uuid::Uuid,
    ) -> Result<Vec<uuid::Uuid>>;
}

pub trait HeadExtension: std::any::Any + Send + Sync {
    fn successor_lineage(&self) -> Option<&'static dyn SuccessorLineage> { None }

    fn catalog_extension(&self) -> Option<&'static dyn crate::catalog::CatalogExtension> { None }

    fn decisions<'a>(&self, _arm: &'a PlacedArm) -> &'a dyn HeadDecisions { &BaseHead }

    /// The ownership generation of the opaque register, when this extension has established one.
    fn routing_generation(&self, _arm: &PlacedArm) -> Option<u64> { None }

    fn close_units(&self, head: DbHead, _digests: &[[u8; 32]], _at: Version) -> DbHead { head }

    fn fold_owner_tables(&self, head: crate::head::HeadState, _at: Version) -> crate::head::HeadState { head }


    fn restored(&self, head: DbHead, _restore: HeadRestore) -> DbHead { head }
    /// Closing copies held at the captured Stage predecessor.
    fn stage_closures(&self, _head: &DbHead) -> Vec<u64> { Vec::new() }

    /// The current or retired independent owner databases an erase reaches.
    fn erasure_owners(&self, _head: &DbHead) -> OwnerDatabases { OwnerDatabases::default() }

    /// The independent owner streams an erase can read through the roots Home lists.
    fn erasure_roots(&self, _head: &DbHead, _catalog: &BoundedCatalog) -> Vec<ErasureCatalogRoot> { Vec::new() }

    /// Current epochs for every owner that must prove collection. A missing epoch blocks certification.
    fn collection_epochs(&self, _head: &DbHead, catalog: &BoundedCatalog) -> Option<Vec<(ShardId, u64)>> {
        (!catalog.requires_catalog_extension()).then(Vec::new)
    }

    fn register_schemas(&self, inventory: &mut SchemaInventory) -> Result<()>;

    fn open(&self, snapshots: &Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead> {
        if let Some(section) = snapshots.sections().iter().find(|section| placed([(section.family(), section.schema())])) {
            return Err(rtdb_value::schema::behind_schema(section.family(), section.schema()));
        }
        DbHead::open_checkpoint_with(snapshots, inventory, frontier, |_| false, |_, _| Ok(Default::default()))
    }

    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<Entry> {
        head.admitted_schemas().require_readable_by(inventory)?;
        Entry::new(head.base_checkpoint_sections()?)
    }

    /// Whether a retained Home log reads frame coordinates from more than its aligned stream.
    fn reads_multiplexed_home(&self, _head: &crate::head::HeadState) -> bool { false }

    /// Whether the root carries the aligned writer's reader lease floor.
    fn carries_reader_lease(&self, _head: &DbHead) -> bool { true }

    fn checkpoint_anchors(&self, _head: &DbHead) -> Result<AnchorTable> {
        Ok(AnchorTable::default())
    }

    fn open_anchors(&self, head: DbHead, anchors: &AnchorTable) -> Result<DbHead> {
        if !anchors.is_empty() {
            return Err(rtdb_value::schema::behind_schema(AnchorAttempts::NAME, AnchorAttempts::ID));
        }
        Ok(head)
    }

    fn birth_families(&self, _head: &DbHead) -> &'static [&'static str] { &[] }

    fn inherit_birth_anchors(&self, _parent: &DbHead, child: DbHead) -> Result<DbHead> { Ok(child) }

    /// Prunes extension state after the common history floor advances.
    fn prune_below(&self, head: DbHead, _floor: Version, _history_floor: Version) -> DbHead { head }

    fn merge_finished(&self, _head: &DbHead, _place: Version) -> bool { false }

    fn referenced_roots(&self, _head: &DbHead) -> Result<Vec<ObjectRef>> {
        Ok(Vec::new())
    }
}

impl dyn HeadExtension + '_ {
    pub fn inventory(&self) -> Result<SchemaInventory> {
        let mut inventory = base_inventory();
        self.register_schemas(&mut inventory)?;
        Ok(inventory)
    }
}

/// The ordinary head and its shared section families.
pub struct BaseHead;

impl HeadExtension for BaseHead {
    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<Entry> {
        head.admitted_schemas().require_readable_by(inventory)?;
        if let Some((family, id)) = head.placed_arm().schema() {
            return Err(rtdb_value::schema::behind_schema(family, id));
        }
        Entry::new(head.base_checkpoint_sections()?)
    }

    fn register_schemas(&self, _inventory: &mut SchemaInventory) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted};
    use rtdb_value::error::{Kind, UnsupportedKind};
    use rtdb_history::lineage::RestoreCause;

    #[test]
    fn head_decisions_and_generation_come_from_the_installed_codec() {
        use crate::history::test_head::TestRouting;
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_value::cell::Cell;

        let base = DbHead::genesis([1; 16]);
        let cell = Cell::At(6);
        assert_eq!(base.placed_decide().owner_shard(cell), ShardId::HOME);
        assert!(base.placed_decide().uses_aligned_effects());
        assert_eq!(base.routing_generation(), None);

        let routed = TestRouting::default().transfer(
            &[PlaceRange::Prefixes { start: [0; 4], end: Some(1u32.to_be_bytes()) }], ShardId(2), 1, 7,
        ).install(&base);
        assert_eq!(routed.placed_decide().owner_shard(cell), ShardId(2));
        assert_eq!(routed.routing_generation(), Some(7));
    }

    #[test]
    fn the_base_head_refuses_an_authenticated_unavailable_section_family() {
        let extension: &dyn HeadExtension = &BaseHead;
        let inventory = extension.inventory().unwrap();
        let admission = SchemaAdmitted::from_single(RestoreCause::NAME, RestoreCause::ID);
        let head = DbHead::genesis([1; 16]);
        let snapshots = extension.checkpoint(&head, &inventory).unwrap();
        let admitted = admission.encode().unwrap();
        let mut sections = snapshots.sections().to_vec();
        let name = <AdmittedSchemas as rtdb_history::Register<SchemaInventory>>::SNAPSHOT;
        let section = sections.iter_mut().find(|section| section.family() == name).unwrap();
        *section = rtdb_value::schema::Framed::from_parts(name.to_owned(), section.schema(), admitted);
        let snapshots = Entry::new(sections).unwrap();
        let error = extension.open(&snapshots, &inventory, Version(0)).err().unwrap();
        assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
    }
}
