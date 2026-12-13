//! Checkpoint interpretation installed by the shard runtime.

use crate::shard_placement::{HeadPlacement, PlacementSnapshot, PlacementTrailSnapshot, PlacementView, ShardPlacement};
use rtdb_fold_persisted::{
    ErasureCatalogRoot, HeadExtension, HeadRestore,
    catalog::{AnchorTable, BoundedCatalog},
    head::HeadState,
    history::{AnchorAttempts, DbHead, HeadDecisions, OwnerDatabases, PlacedArm},
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{Entry, admission::SchemaInventory};
use rtdb_value::{coord::Version, error::Result, schema::Schema};

mod catalog_refs;

pub struct PlacedHead;

impl PlacedHead {
    pub fn schemas() -> Result<SchemaInventory> {
        (&Self as &dyn HeadExtension).inventory()
    }

    pub fn open_catalog(catalog: &BoundedCatalog) -> Result<Option<DbHead>> {
        catalog.head_image_with(&Self, &Self::schemas()?)
    }

    pub(crate) fn admit_birth(head: &DbHead) -> Result<DbHead> {
        let inventory = Self::schemas()?;
        match head.admitted_schemas().lazy_admissions_for(&inventory, |family| {
            family == <rtdb_format::log_record::Record as Schema>::NAME
                || rtdb_fold_persisted::catalog::selects_placed(family)
        })? {
            Some(admission) => head.admit_schemas(admission, &inventory),
            None => Ok(head.clone()),
        }
    }

    pub fn checkpoint_catalog(catalog: &BoundedCatalog, head: &DbHead) -> Result<BoundedCatalog> {
        let extension: &'static dyn HeadExtension = &Self;
        catalog.with_head_image_with(head, extension, &extension.inventory()?)
    }
}

impl HeadExtension for PlacedHead {
    fn successor_lineage(&self) -> Option<&'static dyn rtdb_fold_persisted::SuccessorLineage> {
        Some(&crate::loss_lineage::LossLineage)
    }

    fn catalog_extension(&self) -> Option<&'static dyn rtdb_fold_persisted::catalog::CatalogExtension> {
        Some(&catalog_refs::PlacedCatalog)
    }

    fn decisions<'a>(&self, arm: &'a PlacedArm) -> &'a dyn HeadDecisions {
        arm.downcast_ref::<PlacementView>()
            .map_or(&rtdb_fold_persisted::BaseHead as &dyn HeadDecisions, PlacementView::decisions)
    }

    fn routing_generation(&self, arm: &PlacedArm) -> Option<u64> {
        arm.downcast_ref::<PlacementView>()?.0.routing_generation()
    }

    fn close_units(&self, head: DbHead, digests: &[[u8; 32]], at: Version) -> DbHead {
        head.with_shard_placement(head.shard_placement().close_units(digests, at.0))
    }

    fn fold_owner_tables(&self, head: HeadState, at: Version) -> HeadState {
        let placement = head.meta.shard_placement();
        let mark = placement.mark_fold_state();
        if mark.placed_from() == 0 { return head; }
        let tables = head.placed_table_oids();
        if mark.placed_tables() == &tables { return head; }
        let next = head.meta.with_shard_placement(placement.with_placed_tables(tables, at.0));
        head.with_meta(std::sync::Arc::new(next))
    }

    fn restored(&self, head: DbHead, restore: HeadRestore) -> DbHead {
        fold_restored(head, restore)
    }

    fn stage_closures(&self, head: &DbHead) -> Vec<u64> {
        head.shard_placement().closure_versions().collect()
    }

    fn erasure_owners(&self, head: &DbHead) -> OwnerDatabases {
        head.shard_placement().owner_databases()
    }

    fn erasure_roots(&self, head: &DbHead, catalog: &BoundedCatalog) -> Vec<ErasureCatalogRoot> {
        head.shard_placement().own_streams().filter_map(|(shard, stream)| {
            let listed = catalog.shard_roots().iter().find(|listed| listed.shard == shard)?;
            Some(ErasureCatalogRoot { database: stream.database(), root: listed.root, through: listed.through })
        }).collect()
    }

    fn collection_epochs(&self, head: &DbHead, catalog: &BoundedCatalog) -> Option<Vec<(ShardId, u64)>> {
        let placement = head.shard_placement();
        placement.shards().chain(catalog.shard_roots().iter().map(|root| root.shard))
            .map(|shard| Some((shard, placement.epoch(shard)?))).collect()
    }

    fn register_schemas(&self, inventory: &mut SchemaInventory) -> Result<()> {
        use rtdb_fold_persisted::history::{CarriesFolded, PurgeFrontiers, PurgeLogged, VersionedCarries};

        inventory.add_lazy::<PurgeLogged>()?;
        inventory.add_lazy::<PurgeFrontiers>()?;
        inventory.add_lazy::<CarriesFolded>()?;
        inventory.add_lazy::<VersionedCarries>()?;
        inventory.add_lazy::<PlacementSnapshot>()?;
        inventory.add_lazy::<PlacementTrailSnapshot>()?;
        inventory.add_lazy::<AnchorAttempts>()?;
        inventory.add_lazy::<rtdb_history::lineage::RestoreCause>()?;
        Ok(())
    }

    fn open(&self, snapshots: &Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead> {
        DbHead::open_checkpoint_with(snapshots, inventory, frontier,
            |family| matches!(family, PlacementSnapshot::NAME | PlacementTrailSnapshot::NAME),
            |snapshots, floor| Ok(ShardPlacement::open_checkpoint(snapshots, floor)?.into_head_arm()),
        )
    }

    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<Entry> {
        head.admitted_schemas().require_readable_by(inventory)?;
        let mut sections = head.base_checkpoint_sections()?;
        let floor = head.raised_floor().map_or(0, |raised| raised.position);
        sections.extend(head.shard_placement().checkpoint_sections(floor)?);
        Entry::new(sections)
    }

    fn reads_multiplexed_home(&self, head: &rtdb_fold_persisted::head::HeadState) -> bool {
        !head.catalog().shard_roots().is_empty() || head.meta.shard_placement().own_streams().next().is_some()
    }

    fn carries_reader_lease(&self, head: &DbHead) -> bool {
        head.shard_placement().is_absent()
    }

    fn checkpoint_anchors(&self, head: &DbHead) -> Result<AnchorTable> {
        AnchorTable::new(head.shard_placement().unit_scopes().anchors().clone())
    }

    fn open_anchors(&self, head: DbHead, anchors: &AnchorTable) -> Result<DbHead> {
        if anchors.is_empty() { return Ok(head); }
        if anchors.rows().values().any(|anchor| anchor.erasing.is_some_and(|freeze| freeze.attempt.is_some()))
            && !AnchorAttempts::is_admitted(&head)
        {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::CORRUPT_PAGE,
                "Anchor attempts in a root require their schema admission"));
        }
        let placement = head.shard_placement().with_anchors(anchors.rows().clone());
        Ok(head.with_shard_placement(placement))
    }

    fn birth_families(&self, head: &DbHead) -> &'static [&'static str] {
        if head.shard_placement().unit_scopes().anchors().values()
            .any(|anchor| anchor.erasing.is_some_and(|freeze| freeze.attempt.is_some()))
        {
            &[AnchorAttempts::NAME]
        } else {
            &[]
        }
    }

    fn inherit_birth_anchors(&self, parent: &DbHead, child: DbHead) -> Result<DbHead> {
        self.open_anchors(child, &self.checkpoint_anchors(parent)?.for_birth())
    }

    fn prune_below(&self, head: DbHead, floor: Version, history_floor: Version) -> DbHead {
        let placement = head.shard_placement().prune_history(floor, history_floor);
        head.with_shard_placement(placement)
    }

    fn merge_finished(&self, head: &DbHead, place: Version) -> bool {
        head.shard_placement().merge_finished(place.0)
    }
}

/// Both folds use the same authenticated restore marker. Only shard determines its durable issuance bound.
pub(crate) fn fold_restored(head: DbHead, restore: HeadRestore) -> DbHead {
    let placement = head.shard_placement();
    if placement.is_absent() {
        return head;
    }
    let issued_floor = placement.lease().map_or(0, |lease| lease.through_reservation);
    let mut placement = placement.clone();
    placement.restored_fold(restore.marker.0, restore.cap.0);
    if let Some(position) = restore.home_position {
        placement = placement.restored_at_position(restore.marker.0, position.0);
    }
    head.with_shard_placement(placement).fence_reservations(restore, issued_floor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{BaseHead, history::{AnchorAttempt, AnchorChange, DbHead}};
    use rtdb_format::log_record::shard::{FreezeAttempt, ShardId};
    use rtdb_value::unit_digest::UnitAnchorKey;

    #[test]
    fn each_installed_placed_lazy_family_selects_the_runtime_before_place() -> Result<()> {
        use rtdb_history::admission::SchemaAdmitted;

        let base = (&BaseHead as &dyn HeadExtension).inventory()?;
        let installed = PlacedHead::schemas()?;
        for (family, id) in installed.lazy_write_schemas() {
            let head = DbHead::genesis([1; 16])
                .admit_schemas(SchemaAdmitted::from_single(family, id), &installed)?;
            assert_eq!(head.placed(), !base.reads(family, id), "{family}");
            assert!(head.placed_arm().is_empty());
        }
        Ok(())
    }

    #[test]
    fn collection_keeps_returned_owner_epochs_and_requires_each_listed_epoch() -> Result<()> {
        use rtdb_fold_persisted::catalog::{PageCache, ShardRoot, TableCatalog, catalog_id, root_name};
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_value::{coord::Lsn, object::ObjectRef};

        let base: &dyn HeadExtension = &BaseHead;
        let codec: &dyn HeadExtension = &PlacedHead;
        let head = DbHead::genesis([1; 16]);
        let owner = ShardId(1);
        let unrecorded = ShardId(2);
        let home = uuid::Uuid::from_u128(41);
        let database = uuid::Uuid::from_u128(42);
        let places = [PlaceRange::Prefixes { start: [1, 0, 0, 0], end: Some([2, 0, 0, 0]) }];
        let placement = head.shard_placement().with_prepared_stream(owner, database, 3, 5)?
            .with_transfer(&places, owner, 1, None, 6)?.with_stream(owner, database, 7)?;
        let returned = placement.with_transfer(&places, ShardId::HOME, 1, None, 8)?
            .with_stream(owner, uuid::Uuid::nil(), 9)?;
        let placed = head.with_shard_placement(placement);
        let merged = head.with_shard_placement(returned);
        let empty = BoundedCatalog::empty(catalog_id(home, ShardId::HOME), TableCatalog::default(),
            rtdb_unit_store::memory::writer(), rtdb_keys::memory::lineage_keys().object_names().clone(),
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)));
        assert!(codec.erasure_owners(&merged).retired.contains(&database));
        assert!(codec.collection_epochs(&merged, &empty).unwrap().contains(&(owner, 1)));

        let through = Lsn(4);
        let root = ObjectRef { name: root_name(catalog_id(home, owner), through), digest: [3; 32] };
        let listed = ShardRoot { shard: owner, places: places.to_vec(), frontier: Version(9), through, root };
        let catalog = empty.with_shard_roots(vec![listed.clone()])?;
        assert!(base.erasure_roots(&head, &empty).is_empty());
        assert!(codec.erasure_roots(&placed, &empty).is_empty());
        assert_eq!(codec.erasure_roots(&placed, &catalog), [ErasureCatalogRoot { database, root, through }]);
        assert!(codec.erasure_roots(&merged, &catalog).is_empty());
        let unknown = ObjectRef { name: root_name(catalog_id(home, unrecorded), through), digest: [4; 32] };
        let catalog = empty.with_shard_roots(vec![ShardRoot { shard: unrecorded, root: unknown, ..listed }])?;
        assert!(codec.erasure_roots(&placed, &catalog).is_empty());
        assert!(codec.collection_epochs(&merged, &catalog).is_none());
        assert!(base.collection_epochs(&head, &catalog).is_none());
        Ok(())
    }

    #[test]
    fn the_restore_hook_fences_to_the_lease_and_keeps_aligned_bytes() -> Result<()> {
        use crate::shard_placement::VersionLease;
        use rtdb_format::log_record::reservation::{ReservationEvent, ReservationRecord};
        use rtdb_value::{coord::Lsn, timestamp::Timestamp};

        let head = DbHead::genesis([1; 16]).fold_reservation(&ReservationRecord {
            sequence: 3,
            event: ReservationEvent::Reserved {
                principal: [1; 32], lapse: 900, footprint: rtdb_typed::reservation::Footprint::encode_all(&[]).unwrap(),
            },
        })?;
        let restore = HeadRestore {
            marker: Version(40), cap: Version(30), cap_time: Timestamp(300), home_position: Some(Lsn(17)),
        };
        let codec: &dyn HeadExtension = &PlacedHead;
        let inventory = codec.inventory()?;
        let aligned = codec.restored(head.clone(), restore);
        assert_eq!(codec.checkpoint(&aligned, &inventory)?.encode()?, codec.checkpoint(&head, &inventory)?.encode()?);

        let placement = head.shard_placement().with_lease(VersionLease {
            through_version: 50, through_micros: 900, through_reservation: 9,
        }, &[], 1, Some(1))?;
        let placed = codec.restored(head.with_shard_placement(placement), restore);
        let fence = placed.reservation_register().reservation_fence().unwrap();
        assert_eq!((fence.through, fence.marker, fence.cap, fence.cap_time), (9, 40, 30, Some(300)));
        assert_eq!(placed.reservation_register().reservations().count(), 0);
        let fold = placed.shard_placement().mark_fold(40, 50, 900, 1);
        assert_eq!((fold.incarnation.marker_lsn, fold.incarnation.marker_version), (17, 40));
        Ok(())
    }

    #[test]
    fn an_attempt_bearing_birth_root_repeats_its_admission() -> Result<()> {
        let head = DbHead::genesis([1; 16]);
        assert!(head.inherited_birth_admission(&PlacedHead)?.is_none());
        let inventory = PlacedHead::schemas()?;
        let admission = head.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: 2, h: 3 };
        let open = head.with_placed_arm(rtdb_fold_persisted::history::PlacedArm::new(crate::PlacementView::default())).fold_anchor(&UnitAnchorKey::of(b"birth freeze")?, &AnchorChange::Erasing {
            plan: [7; 32], since_micros: 4, attempt: AnchorAttempt::Known(attempt),
        })?;
        assert!(open.inherited_birth_admission(&BaseHead)?.is_none());
        assert!(open.inherited_birth_admission(&PlacedHead).is_err());
        let admitted = open.admit_schemas(admission, &inventory)?;
        assert_eq!(admitted.inherited_birth_admission(&PlacedHead)?.unwrap().schemas().collect::<Vec<_>>(),
            [(AnchorAttempts::NAME, AnchorAttempts::ID)]);
        Ok(())
    }
}
